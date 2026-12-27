-- The wire protocol as one table: constants plus the encode_* and decode_*
-- halves. Callers require this; only the codec itself requires the parts.
local M = {}

for _, part in ipairs({
    require("src.wire.constants"),
    require("src.wire.encoder"),
    -- Parenthesised: a trailing require would also contribute its second
    -- return value (the file path) to the list.
    (require("src.wire.decoder")),
}) do
    for name, value in pairs(part) do
        assert(M[name] == nil, "duplicate protocol symbol: " .. name)
        M[name] = value
    end
end

return M
