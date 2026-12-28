"""Splitting extracted text into chunks by file type: plain text, markdown, CSV,
notebooks, and code (by symbol, with tree-sitter where a grammar exists)."""

import ast
import csv
import hashlib
import io
import json
import re
import warnings
from dataclasses import replace
from typing import Any, Dict, List, Optional

import tree_sitter_bash
import tree_sitter_c
import tree_sitter_c_sharp
import tree_sitter_cpp

try:
    import tree_sitter_dockerfile
except ImportError:  # pragma: no cover - dependency is declared by the server
    tree_sitter_dockerfile = None
import tree_sitter_go
import tree_sitter_java
import tree_sitter_javascript
import tree_sitter_python
import tree_sitter_rust
import tree_sitter_sql
import tree_sitter_typescript
import tree_sitter_yaml
import tree_sitter_zig
from llama_index.core.node_parser import SentenceSplitter
from tree_sitter import Language, Parser

from core.knowledge.documents.constants import (
    CHUNK_OVERLAP_TOKENS,
    CHUNK_SIZE_TOKENS,
)
from core.knowledge.documents.extraction_models import DocumentChunk
from core.knowledge.documents.lines import split_lines

# Module-level splitter — constructing SentenceSplitter loads a tokenizer,
# so we create it once rather than on every split_text() call.
_SPLITTER = SentenceSplitter(
    chunk_size=CHUNK_SIZE_TOKENS,
    chunk_overlap=CHUNK_OVERLAP_TOKENS,
)


_CODE_LANGUAGES = {
    ".bash": "bash", ".c": "c", ".cpp": "cpp", ".cs": "c_sharp",
    ".dockerfile": "dockerfile",
    ".go": "go", ".h": "c", ".hpp": "cpp", ".java": "java",
    ".js": "javascript", ".jsx": "javascript", ".kt": "kotlin",
    ".php": "php", ".py": "python", ".rb": "ruby", ".rs": "rust",
    ".sh": "bash", ".sql": "sql", ".swift": "swift", ".ts": "typescript",
    ".tsx": "typescript", ".vue": "vue", ".yaml": "yaml", ".yml": "yaml",
    ".zig": "zig", ".zsh": "bash",
}


_SYMBOL_PATTERN = re.compile(
    r"^(?:(?:export\s+)?(?:async\s+)?)?"
    r"(?:def|class|function|interface|type|func|struct|enum)\s+"
    r"([A-Za-z_$][\w$]*)"
)


_CODE_CHUNK_TARGET_CHARS = 2_400


_NOTEBOOK_CELL_HEADER = re.compile(
    r"^\[\[KNOGGIN_NOTEBOOK_CELL index=(\d+) type=(code|markdown) length=(\d+)\]\]\n",
    re.MULTILINE,
)


_DOCKERFILE_INSTRUCTION_PATTERN = re.compile(r"^([A-Za-z]+)(?:\s|$)")


_MARKDOWN_HEADING = re.compile(r"^(#{1,6})\s+(.+?)\s*#*\s*$")


_TEXT_CHUNK_TARGET_CHARS = CHUNK_SIZE_TOKENS * 4


def _fingerprint(value: Dict[str, Any]) -> str:
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()


# Bumped when code chunking changes, so files indexed before it are reindexed.
# Revision 2 splits classes, impls and namespaces at their methods.
_CODE_CHUNKING_REVISION = 2


def _method_chunked_extensions() -> set[str]:
    return {
        extension
        for extension, language in _CODE_LANGUAGES.items()
        if language in _MEMBER_RULES and extension in _TREE_SITTER_LANGUAGES
    }


def code_chunking_fingerprints() -> dict[str, str]:
    """Parser identities of code files whose chunks follow the current revision."""
    return {
        extension: _fingerprint(_exact_text_configuration(extension))
        for extension in sorted(_method_chunked_extensions())
    }


def _exact_text_configuration(extension: str) -> Dict[str, Any]:
    extension = extension.lower()
    configuration: Dict[str, Any] = {"format": extension, "mode": "exact_text"}
    if extension == ".ipynb":
        configuration["knoggin_projection_revision"] = 2
    elif extension in _method_chunked_extensions():
        configuration["knoggin_chunking_revision"] = _CODE_CHUNKING_REVISION
    return configuration


def _dockerfile_language() -> Optional[Language]:
    """Load the Dockerfile grammar while isolating its legacy handle warning."""
    language_factory = getattr(tree_sitter_dockerfile, "language", None)
    if language_factory is None:
        return None
    # tree-sitter-dockerfile 0.2.0 still exports an integer language handle.
    # Remove this narrow filter once it adopts Tree-sitter's capsule-based API.
    with warnings.catch_warnings():
        warnings.filterwarnings(
            "ignore",
            message="int argument support is deprecated",
            category=DeprecationWarning,
        )
        return Language(language_factory())


# Languages are immutable and safe to share. Parsers are created per call
# because document indexing can split files concurrently on worker threads.
_TREE_SITTER_LANGUAGES = {
    ".bash": Language(tree_sitter_bash.language()),
    ".c": Language(tree_sitter_c.language()),
    ".cpp": Language(tree_sitter_cpp.language()),
    ".cs": Language(tree_sitter_c_sharp.language()),
    ".go": Language(tree_sitter_go.language()),
    ".h": Language(tree_sitter_c.language()),
    ".hpp": Language(tree_sitter_cpp.language()),
    ".java": Language(tree_sitter_java.language()),
    ".js": Language(tree_sitter_javascript.language()),
    ".jsx": Language(tree_sitter_javascript.language()),
    ".py": Language(tree_sitter_python.language()),
    ".rs": Language(tree_sitter_rust.language()),
    ".sh": Language(tree_sitter_bash.language()),
    ".sql": Language(tree_sitter_sql.language()),
    ".ts": Language(tree_sitter_typescript.language_typescript()),
    ".tsx": Language(tree_sitter_typescript.language_tsx()),
    ".yaml": Language(tree_sitter_yaml.language()),
    ".yml": Language(tree_sitter_yaml.language()),
    ".zig": Language(tree_sitter_zig.language()),
    ".zsh": Language(tree_sitter_bash.language()),
}
_DOCKERFILE_LANGUAGE = _dockerfile_language()
if _DOCKERFILE_LANGUAGE is not None:
    _TREE_SITTER_LANGUAGES[".dockerfile"] = _DOCKERFILE_LANGUAGE


_TREE_SITTER_SYMBOL_TYPES = {
    "bash": {"function_definition"},
    "c": {
        "enum_specifier",
        "function_definition",
        "struct_specifier",
        "type_definition",
    },
    "c_sharp": {
        "class_declaration",
        "enum_declaration",
        "interface_declaration",
        "struct_declaration",
    },
    "cpp": {
        "class_specifier",
        "enum_specifier",
        "function_definition",
        "namespace_definition",
        "struct_specifier",
    },
    "dockerfile": {"from_instruction", "run_instruction"},
    "go": {"function_declaration", "method_declaration", "type_declaration"},
    "java": {"class_declaration", "enum_declaration", "interface_declaration"},
    "javascript": {
        "class_declaration",
        "function_declaration",
        "interface_declaration",
        "lexical_declaration",
    },
    "python": {"class_definition", "function_definition"},
    "rust": {
        "const_item",
        "enum_item",
        "function_item",
        "impl_item",
        "mod_item",
        "static_item",
        "struct_item",
        "trait_item",
        "type_item",
    },
    "sql": {"statement"},
    "typescript": {
        "class_declaration",
        "enum_declaration",
        "function_declaration",
        "interface_declaration",
        "type_alias_declaration",
    },
    "yaml": set(),
    "zig": {"function_declaration", "test_declaration", "variable_declaration"},
}


_TREE_SITTER_WRAPPER_TYPES = {
    "ambient_declaration",
    "decorated_definition",
    "export_statement",
}


# Class-like declarations whose methods get their own chunks, as Python's do:
# a whole class cut every few thousand characters splits methods at random
# lines and leaves them without names. Per language: the containers walked,
# the members that become boundaries, the other declarations that become
# boundaries when nested, and scopes (namespaces, modules) walked through.
_MEMBER_RULES = {
    "typescript": (
        {"class_declaration", "abstract_class_declaration"},
        {"method_definition"},
        set(),
        set(),
    ),
    "javascript": ({"class_declaration"}, {"method_definition"}, set(), set()),
    "java": (
        {"class_declaration", "enum_declaration", "record_declaration"},
        {"method_declaration", "constructor_declaration"},
        {"interface_declaration", "annotation_type_declaration"},
        set(),
    ),
    "c_sharp": (
        {"class_declaration", "struct_declaration", "record_declaration"},
        {"method_declaration", "constructor_declaration"},
        {"interface_declaration", "enum_declaration"},
        {"namespace_declaration"},
    ),
    "cpp": (
        {"class_specifier", "struct_specifier"},
        {"function_definition"},
        {"enum_specifier"},
        {"namespace_definition"},
    ),
    "rust": ({"impl_item", "trait_item"}, {"function_item"}, set(), {"mod_item"}),
}


# Lines just above a member that belong to it: its doc comment, decorators
# and attributes.
_MAX_LEAD_COMMENT_LINES = 20


_MEMBER_LEAD_TYPES = {
    "attribute_item",
    "block_comment",
    "comment",
    "decorator",
    "line_comment",
}


def split_text(text: str) -> List[str]:
    chunks = [chunk.strip() for chunk in _SPLITTER.split_text(text)]
    chunks = [chunk for chunk in chunks if chunk]
    if not chunks:
        raise ValueError("Document produced no non-empty chunks")
    return chunks


def split_document(
    text: str,
    *,
    extension: str,
) -> List[DocumentChunk]:
    """Split prose generically and source code on line-preserving sections."""
    language = _CODE_LANGUAGES.get(extension.lower())
    normalized_extension = extension.lower()
    if normalized_extension == ".ipynb":
        return _split_notebook(text)
    if normalized_extension == ".csv":
        return _split_csv(text)
    if normalized_extension == ".md":
        return _split_markdown(text)
    if language is None:
        return _split_text_with_lines(text)
    return _split_code(text, language, extension.lower())


def _split_text_with_lines(
    text: str,
    *,
    start_line: int = 1,
    section_path: Optional[tuple[str, ...]] = None,
) -> List[DocumentChunk]:
    """Split prose on whole lines, preserving exact one-based line spans."""

    lines = split_lines(text)
    if not lines:
        raise ValueError("Document produced no non-empty chunks")

    chunks: List[DocumentChunk] = []
    current: List[str] = []
    current_start = start_line
    current_size = 0
    for line_offset, line in enumerate(lines):
        line_number = start_line + line_offset
        line_size = len(line) + 1
        if current and current_size + line_size > _TEXT_CHUNK_TARGET_CHARS:
            chunk = _line_chunk(current, current_start, section_path)
            if chunk is not None:
                chunks.append(chunk)
            current = []
            current_start = line_number
            current_size = 0
        if not current and line_size > _TEXT_CHUNK_TARGET_CHARS:
            for excerpt in split_text(line):
                chunks.append(
                    DocumentChunk(
                        content=excerpt,
                        start_line=line_number,
                        end_line=line_number,
                        section_path=section_path,
                    )
                )
            current_start = line_number + 1
            continue
        if not current:
            current_start = line_number
        current.append(line)
        current_size += line_size

    chunk = _line_chunk(current, current_start, section_path)
    if chunk is not None:
        chunks.append(chunk)
    if not chunks:
        raise ValueError("Document produced no non-empty chunks")
    return chunks


def _line_chunk(
    lines: List[str],
    start_line: int,
    section_path: Optional[tuple[str, ...]],
) -> Optional[DocumentChunk]:
    non_empty = [index for index, line in enumerate(lines) if line.strip()]
    if not non_empty:
        return None
    first, last = non_empty[0], non_empty[-1]
    return DocumentChunk(
        content="\n".join(lines[first : last + 1]),
        start_line=start_line + first,
        end_line=start_line + last,
        section_path=section_path,
    )


def _split_markdown(text: str) -> List[DocumentChunk]:
    """Keep Markdown chunks inside their active heading path."""

    lines = split_lines(text)
    if not lines:
        raise ValueError("Document produced no non-empty chunks")
    chunks: List[DocumentChunk] = []
    section_start = 0
    section_path: Optional[tuple[str, ...]] = None
    active_path: List[str] = []

    for line_index, line in enumerate(lines):
        heading = _MARKDOWN_HEADING.match(line)
        if heading is None:
            continue
        if line_index > section_start and any(
            part.strip() for part in lines[section_start:line_index]
        ):
            chunks.extend(
                _split_text_with_lines(
                    "\n".join(lines[section_start:line_index]),
                    start_line=section_start + 1,
                    section_path=section_path,
                )
            )
        level = len(heading.group(1))
        title = heading.group(2).strip()
        active_path = active_path[: level - 1]
        active_path.append(title)
        section_path = tuple(active_path)
        section_start = line_index

    if section_start < len(lines) and any(part.strip() for part in lines[section_start:]):
        chunks.extend(
            _split_text_with_lines(
                "\n".join(lines[section_start:]),
                start_line=section_start + 1,
                section_path=section_path,
            )
        )
    if not chunks:
        raise ValueError("Document produced no non-empty chunks")
    return chunks


def _split_csv(text: str) -> List[DocumentChunk]:
    """Split CSV data into bounded chunks with one-based data-row ranges."""

    rows = _parse_csv_rows(text)
    if len(rows) < 2:
        raise ValueError("CSV document contains no data rows")

    header = _render_csv_row(rows[0])
    if len(header) + 1 >= _TEXT_CHUNK_TARGET_CHARS:
        raise ValueError("CSV header exceeds the document chunk size limit")
    chunks: List[DocumentChunk] = []
    current: List[str] = []
    start_row = 1
    current_size = len(header) + 1
    for row_number, row in enumerate(rows[1:], start=1):
        rendered = _render_csv_row(row)
        if len(header) + 1 + len(rendered) > _TEXT_CHUNK_TARGET_CHARS:
            # A wide row used to fail the whole file permanently. Give it its
            # own chunks instead, each with the header and the row's exact range.
            if current:  # pragma: no cover
                chunks.append(
                    DocumentChunk(
                        content="\n".join([header, *current]),
                        chunk_kind="csv",
                        start_row=start_row,
                        end_row=row_number - 1,
                    )
                )
                current = []
                current_size = len(header) + 1
            for excerpt in split_text(rendered):
                chunks.append(
                    DocumentChunk(
                        content="\n".join([header, excerpt]),
                        chunk_kind="csv",
                        start_row=row_number,
                        end_row=row_number,
                    )
                )
            start_row = row_number + 1
            continue
        if current and current_size + len(rendered) + 1 > _TEXT_CHUNK_TARGET_CHARS:
            chunks.append(
                DocumentChunk(
                    content="\n".join([header, *current]),
                    chunk_kind="csv",
                    start_row=start_row,
                    end_row=row_number - 1,
                )
            )
            current = []
            start_row = row_number
            current_size = len(header) + 1
        current.append(rendered)
        current_size += len(rendered) + 1
    if current:
        chunks.append(
            DocumentChunk(
                content="\n".join([header, *current]),
                chunk_kind="csv",
                start_row=start_row,
                end_row=len(rows) - 1,
            )
        )
    return chunks


def _render_csv_row(row: List[str]) -> str:
    output = io.StringIO(newline="")
    csv.writer(output, lineterminator="").writerow(row)
    return output.getvalue()


def csv_data_rows(text: str) -> List[str]:
    """Return exact rendered data rows for a bounded CSV document read."""

    rows = _parse_csv_rows(text)
    if len(rows) < 2:
        raise ValueError("CSV document contains no data rows")
    return [_render_csv_row(row) for row in rows[1:]]


def _parse_csv_rows(text: str) -> List[List[str]]:
    try:
        return list(csv.reader(io.StringIO(text, newline="")))
    except csv.Error as exc:
        raise ValueError("CSV document is invalid") from exc


def _split_notebook(text: str) -> List[DocumentChunk]:
    chunks = []
    position = 0
    lines_before_position = 0
    while position < len(text):
        match = _NOTEBOOK_CELL_HEADER.match(text, position)
        if match is None:
            raise ValueError("Notebook produced no recognizable cells")
        cell_number, cell_type, source_length = match.groups()
        # The serialized header is one line; chunk ranges refer to this same
        # snapshot text, which is what read_document later slices.
        lines_before_source = lines_before_position + 1
        end = match.end() + int(source_length)
        if end > len(text):
            raise ValueError("Notebook cell content is incomplete")
        content = text[match.end() : end]
        position = end
        lines_before_position = lines_before_source + content.count("\n")
        if position < len(text):
            if not text.startswith("\n\n", position):
                raise ValueError("Notebook cell separator is invalid")
            position += 2
            # The separator ends the cell's last line, then one empty line.
            lines_before_position += 2
        if not content.strip():
            continue
        try:
            if cell_type == "code":
                lines = split_lines(content)
                non_empty = [index for index, line in enumerate(lines) if line.strip()]
                first, last = non_empty[0], non_empty[-1]
                cell_chunks = _split_code_sections(
                    "\n".join(lines[first : last + 1]),
                    "notebook",
                    [],
                    line_offset=first,
                )
            else:
                cell_chunks = _split_text_with_lines(content)
        except ValueError as exc:
            raise ValueError(f"Notebook cell {cell_number}: {exc}") from exc
        chunks.extend(
            replace(
                chunk,
                language="notebook",
                chunk_kind=f"notebook_{cell_type}",
                symbol_name=f"cell {cell_number}",
                start_line=chunk.start_line + lines_before_source,
                end_line=chunk.end_line + lines_before_source,
            )
            for chunk in cell_chunks
        )
    if not chunks:
        raise ValueError("Notebook produced no non-empty cells")
    return chunks


def embedding_text(chunk: DocumentChunk, relative_path: str) -> str:
    """Add stable source context to code embeddings without altering stored text."""
    if chunk.language is None:
        return chunk.content
    header = [f"File: {relative_path}", f"Language: {chunk.language}"]
    if chunk.symbol_name:
        header.append(f"Symbol: {chunk.symbol_name}")
    return "\n".join(header) + "\n\n" + chunk.content


def _split_code(
    text: str,
    language: str,
    extension: str,
) -> List[DocumentChunk]:
    tree_sitter_chunks = _split_code_with_tree_sitter(
        text,
        language,
        extension,
    )
    if tree_sitter_chunks is not None:
        return tree_sitter_chunks
    return _split_code_with_regex(text, language)


def _split_code_with_tree_sitter(
    text: str,
    language: str,
    extension: str,
) -> Optional[List[DocumentChunk]]:
    tree_sitter_language = _TREE_SITTER_LANGUAGES.get(extension)
    symbol_types = _TREE_SITTER_SYMBOL_TYPES.get(language)
    if tree_sitter_language is None or symbol_types is None:
        return None

    source = text.encode("utf-8")
    tree = Parser(tree_sitter_language).parse(source)
    if language == "zig":
        boundaries = _zig_boundaries(tree.root_node, source)
    elif language == "yaml":
        boundaries = _yaml_boundaries(tree.root_node, source)
    else:
        boundaries = []
        for node in tree.root_node.named_children:
            symbol_node = _unwrap_tree_sitter_node(node, symbol_types)
            if symbol_node is None:
                continue
            symbol_name = _tree_sitter_symbol_name(
                symbol_node,
                source,
                language,
            )
            if symbol_name is None:
                continue
            boundaries.append((node.start_point.row, symbol_name))
        if language == "python":
            boundaries.extend(_python_method_boundaries(text))
            boundaries.sort(key=lambda boundary: boundary[0])
        elif language in _MEMBER_RULES:
            boundaries.extend(
                _member_boundaries(tree.root_node, source, language, symbol_types)
            )
            boundaries.sort(key=lambda boundary: boundary[0])
    if not boundaries:
        return None
    return _split_code_sections(text, language, boundaries)


def _python_method_boundaries(
    text: str,
) -> List[tuple[int, str]]:
    """Return direct Python class methods with qualified names."""
    try:
        # ast counts a lone "\r" as a newline but split_lines does not; blank it
        # so row numbers match the line splitting used for the chunks.
        module = ast.parse(re.sub(r"\r(?!\n)", " ", text))
    except SyntaxError:
        return []
    boundaries = []
    for declaration in module.body:
        if not isinstance(declaration, ast.ClassDef):
            continue
        for member in declaration.body:
            if not isinstance(member, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            start_line = min(
                (decorator.lineno for decorator in member.decorator_list),
                default=member.lineno,
            )
            boundaries.append(
                (start_line - 1, f"{declaration.name}.{member.name}")
            )
    return boundaries


def _member_boundaries(
    root_node, source: bytes, language: str, symbol_types
) -> List[tuple[int, str]]:
    """Methods of classes (and Rust impls) with qualified names, and the
    declarations inside namespaces and modules."""
    containers, members, nested, scopes = _MEMBER_RULES[language]
    boundaries: List[tuple[int, str]] = []

    def body(node):
        found = node.child_by_field_name("body")
        if found is not None:
            return found
        return next(
            (
                child for child in node.named_children
                if child.type.endswith(("_body", "declaration_list"))
            ),
            None,
        )

    def visit_container(node, name: str) -> None:
        block = body(node)
        if block is None:
            return
        for child in block.named_children:
            inner = _unwrap_member(child)
            if inner.type in members:
                member = _member_name(inner, source, language)
                if member:
                    boundaries.append((_lead_row(child), f"{name}.{member}"))
            elif inner.type in containers or inner.type in nested:
                child_name = _container_name(inner, source, language)
                if not child_name:
                    continue
                qualified = f"{name}.{child_name}"
                boundaries.append((_lead_row(child), qualified))
                if inner.type in containers:
                    visit_container(inner, qualified)

    def visit_scope(nodes, top_level: bool) -> None:
        for node in nodes:
            inner = _unwrap_tree_sitter_node(
                node, containers | nested | scopes | symbol_types
            )
            if inner is None:
                continue
            if inner.type in scopes:
                block = body(inner)
                if block is not None:
                    visit_scope(block.named_children, top_level=False)
                continue
            if inner.type in containers:
                name = _container_name(inner, source, language)
            elif language == "cpp" and inner.type == "function_definition":
                name = _member_name(inner, source, language)
            else:
                name = _tree_sitter_symbol_name(inner, source, language)
            if not name:
                continue
            # Top-level declarations are boundaries already, except those the
            # top-level pass cannot name (a Rust impl has no name field).
            if not top_level or _tree_sitter_symbol_name(inner, source, language) is None:
                boundaries.append((_lead_row(node), name))
            if inner.type in containers:
                visit_container(inner, name)

    visit_scope(root_node.named_children, top_level=True)
    return boundaries


def _unwrap_member(node):
    """A member inside a wrapper, such as a C++ template declaration."""
    if node.type == "template_declaration":
        return next(
            (
                child for child in node.named_children
                if child.type not in {"template_parameter_list"}
            ),
            node,
        )
    return node


def _lead_row(node) -> int:
    """The first line of a member, with its doc comment, decorators and
    attributes when they sit directly above it.

    A comment block longer than a doc comment (over _MAX_LEAD_COMMENT_LINES)
    is left where it is: it would bury the member under unrelated text.
    """
    start = node.start_point.row
    without_comments = start
    previous = node.prev_named_sibling
    while previous is not None and previous.type in _MEMBER_LEAD_TYPES:
        # A line comment can end at column 0 of the next line (its newline).
        end = previous.end_point.row - (previous.end_point.column == 0)
        if not start - 1 <= end < start:
            break
        start = previous.start_point.row
        if "comment" not in previous.type and without_comments == end + 1:
            without_comments = start
        previous = previous.prev_named_sibling
    if node.start_point.row - start > _MAX_LEAD_COMMENT_LINES:
        return without_comments
    return start


def _container_name(node, source: bytes, language: str) -> Optional[str]:
    if language == "rust" and node.type == "impl_item":
        target = node.child_by_field_name("type")
        if target is None:
            return None
        return _tree_sitter_node_text(target, source).split("<", 1)[0].strip()
    return _tree_sitter_symbol_name(node, source, language)


def _member_name(node, source: bytes, language: str) -> Optional[str]:
    if language == "cpp":
        declarator = node.child_by_field_name("declarator")
        while declarator is not None and declarator.type != "function_declarator":
            declarator = declarator.child_by_field_name("declarator")
        if declarator is None:
            return None
        name = declarator.child_by_field_name("declarator")
        return _tree_sitter_node_text(name, source) if name is not None else None
    name = node.child_by_field_name("name")
    return _tree_sitter_node_text(name, source) if name is not None else None


def _zig_boundaries(root_node, source: bytes) -> List[tuple[int, str]]:
    """Find file declarations and methods inside named Zig containers."""
    boundaries: List[tuple[int, str]] = []
    container_types = {"struct_declaration", "enum_declaration", "union_declaration"}

    def visit(nodes, scope: str = "") -> None:
        for node in nodes:
            if node.type == "function_declaration":
                name_node = node.child_by_field_name("name")
            elif node.type == "variable_declaration":
                name_node = next(
                    (child for child in node.named_children if child.type == "identifier"),
                    None,
                )
            elif node.type == "test_declaration":
                name_node = next(
                    (child for child in node.named_children if child.type == "string"),
                    None,
                )
            else:
                continue
            if name_node is None:
                continue
            name = _tree_sitter_node_text(name_node, source)
            if node.type == "test_declaration":
                name = f"test {name}"
            symbol_name = f"{scope}.{name}" if scope else name
            boundaries.append((node.start_point.row, symbol_name))
            if node.type == "variable_declaration":
                container = next(
                    (child for child in node.named_children if child.type in container_types),
                    None,
                )
                if container is not None:
                    visit(container.named_children, symbol_name)

    visit(root_node.named_children)
    return boundaries


def _unwrap_tree_sitter_node(node, symbol_types):
    """Return a supported declaration inside one top-level wrapper node."""
    if node.type.endswith("_instruction"):
        return node
    if node.type in symbol_types:
        return node
    if node.type not in _TREE_SITTER_WRAPPER_TYPES:
        return None
    for child in node.named_children:
        if child.type in symbol_types:
            return child
    return None


def _tree_sitter_symbol_name(
    node,
    source: bytes,
    language: str,
) -> Optional[str]:
    name_node = node.child_by_field_name("name")
    if name_node is not None:
        return _tree_sitter_node_text(name_node, source)
    if language in {"c", "cpp", "go", "sql"}:
        return _first_identifier(node, source)
    if language == "dockerfile":
        return node.type.removesuffix("_instruction").upper()
    return None


def _yaml_boundaries(root_node, source: bytes) -> List[tuple[int, str]]:
    """Return top-level mapping keys as YAML retrieval sections."""
    document = next(
        (node for node in root_node.named_children if node.type == "document"),
        None,
    )
    if document is None:
        return []
    mapping = next(
        (
            node
            for node in document.children[0].named_children
            if node.type == "block_mapping"
        ),
        None,
    )
    if mapping is None:
        return []
    boundaries = []
    for pair in mapping.named_children:
        if pair.type != "block_mapping_pair":
            continue
        key = pair.child_by_field_name("key")
        if key is not None:
            boundaries.append(
                (pair.start_point.row, _tree_sitter_node_text(key, source))
            )
    return boundaries


def _first_identifier(node, source: bytes) -> Optional[str]:
    if node.type in {"identifier", "type_identifier", "word"}:
        return _tree_sitter_node_text(node, source)
    for child in node.named_children:
        identifier = _first_identifier(child, source)
        if identifier is not None:
            return identifier
    return None


def _tree_sitter_node_text(node, source: bytes) -> str:
    return source[node.start_byte : node.end_byte].decode("utf-8")


def _split_code_with_regex(text: str, language: str) -> List[DocumentChunk]:
    lines = split_lines(text)
    if not lines:
        raise ValueError("Document produced no non-empty chunks")
    boundaries = []
    for index, line in enumerate(lines):
        if language == "dockerfile":
            match = _DOCKERFILE_INSTRUCTION_PATTERN.match(line)
        else:
            match = _SYMBOL_PATTERN.match(line) if line == line.lstrip() else None
        if match:
            boundaries.append((index, match.group(1).upper() if language == "dockerfile" else match.group(1)))
    return _split_code_sections(text, language, boundaries)


def _split_code_sections(
    text: str,
    language: str,
    boundaries: List[tuple[int, str]],
    *,
    line_offset: int = 0,
) -> List[DocumentChunk]:
    lines = split_lines(text)
    if not lines:
        raise ValueError("Document produced no non-empty chunks")
    section_starts = [(0, None)]
    for start, symbol_name in boundaries:
        if start > 0 and start != section_starts[-1][0]:
            section_starts.append((start, symbol_name))
        elif start == 0:
            section_starts[0] = (0, symbol_name)

    chunks = []
    for index, (section_start, symbol_name) in enumerate(section_starts):
        section_end = (
            section_starts[index + 1][0]
            if index + 1 < len(section_starts)
            else len(lines)
        )
        section_lines = lines[section_start:section_end]
        # Split oversized sections by line length while retaining exact ranges.
        current = []
        current_chars = 0
        start = section_start
        for line_index, line in enumerate(section_lines, start=section_start):
            if len(line) > _CODE_CHUNK_TARGET_CHARS:
                # One very long line (generated code, embedded data) used to
                # fail the whole file permanently. As for text, split it into
                # excerpts that each point at that exact line.
                if current:
                    chunks.append(
                        _code_chunk(current, language, start + line_offset, symbol_name)
                    )
                    current = []
                    current_chars = 0
                line_number = line_index + line_offset + 1
                for excerpt in split_text(line):
                    chunks.append(DocumentChunk(
                        content=excerpt,
                        language=language,
                        chunk_kind="code",
                        symbol_name=symbol_name,
                        start_line=line_number,
                        end_line=line_number,
                    ))
                start = line_index + 1
                continue
            if current and current_chars + len(line) + 1 > _CODE_CHUNK_TARGET_CHARS:
                chunks.append(
                    _code_chunk(current, language, start + line_offset, symbol_name)
                )
                current = []
                current_chars = 0
                start = line_index
            current.append(line)
            current_chars += len(line) + 1
        if current:
            chunks.append(
                _code_chunk(current, language, start + line_offset, symbol_name)
            )
    return [chunk for chunk in chunks if chunk.content]


def _code_chunk(
    lines: List[str],
    language: str,
    start_index: int,
    symbol_name: Optional[str],
) -> DocumentChunk:
    content = "\n".join(lines).strip()
    return DocumentChunk(
        content=content,
        language=language,
        chunk_kind="code",
        symbol_name=symbol_name,
        start_line=start_index + 1,
        end_line=start_index + len(lines),
    )
