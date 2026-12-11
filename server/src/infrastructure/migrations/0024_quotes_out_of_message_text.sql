-- A message stores only what the user typed. The response excerpts it refers
-- to stay in its metadata and are added when it is read, so an excerpt of a
-- message the user later forgets can be shown as forgotten while the rest of
-- the message stays. Remove the excerpt block earlier versions appended to the
-- stored text, only where it is exactly the block those versions wrote.
WITH rendered AS (
    SELECT message.message_id,
           message.project_id,
           E'\n\n**Response excerpts I am referring to:**\n' || string_agg(
               'Assistant message ' || (annotation.item ->> 'message_id')
               || ', selected text: ' || (annotation.item ->> 'quote'),
               E'\n' ORDER BY annotation.position
           ) AS block
    FROM public.messages AS message
    CROSS JOIN LATERAL jsonb_array_elements(message.metadata -> 'response_annotations')
        WITH ORDINALITY AS annotation(item, position)
    WHERE message.role = 'user'
      AND jsonb_typeof(message.metadata -> 'response_annotations') = 'array'
    GROUP BY message.message_id, message.project_id
)
UPDATE public.messages AS message
SET content = left(message.content, length(message.content) - length(rendered.block))
FROM rendered
WHERE message.message_id = rendered.message_id
  AND message.project_id = rendered.project_id
  AND right(message.content, length(rendered.block)) = rendered.block;
