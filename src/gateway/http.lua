-- HTTP/1.1 request parsing and response writing for the gateway.
local socket  = require("socket")
local json    = require("dkjson")
local Reactor = require("src.net.reactor")

local M = {}

local HEADER_DEADLINE = 10
local BODY_DEADLINE   = 30
local WRITE_DEADLINE  = 30
local MAX_HEADERS = 16 * 1024
local MAX_BODY = 16 * 1024 * 1024

-- How long, and how much, an unread request body is drained after an early
-- reply. Closing with unread data makes TCP reset, which can destroy the reply.
local LINGER_DEADLINE = 1
local LINGER_BYTES    = 256 * 1024

local STATUS = {
    [200] = "OK", [201] = "Created", [204] = "No Content",
    [400] = "Bad Request", [401] = "Unauthorized", [404] = "Not Found",
    [405] = "Method Not Allowed", [408] = "Request Timeout",
    [413] = "Payload Too Large", [431] = "Request Header Fields Too Large",
    [500] = "Internal Server Error", [501] = "Not Implemented",
    [502] = "Bad Gateway", [503] = "Service Unavailable",
}

-- One read of up to `n` bytes. Returns the data, or nil, err, status; a nil
-- status means the peer is gone and there is nobody to answer.
local function read_some(reactor, sock, n, deadline)
    while true do
        local chunk, err, partial = sock:receive(n)
        local data = chunk or partial
        if data and #data > 0 then return data end
        if Reactor.would_block(err) then
            if socket.gettime() > deadline
                or not reactor:park(sock, err, "read", deadline) then
                return nil, "read deadline", 408
            end
        else
            return nil, err == "closed" and "peer closed" or tostring(err)
        end
    end
end

local function parse_headers(block)
    local headers = {}
    for line in block:gmatch("([^\r\n]+)") do
        -- A line folded onto the previous one, or with a space before the
        -- colon, is read differently by different servers: refuse both.
        local name, value = line:match("^([%w!#$%%&'*+%-.^_`|~]+):[ \t]*(.-)[ \t]*$")
        if not name then return nil, "malformed header line" end
        name = name:lower()
        if headers[name] == nil then
            headers[name] = value
        elseif name == "content-length" then
            return nil, "duplicate Content-Length"
        else
            headers[name] = headers[name] .. ", " .. value
        end
    end
    return headers
end

local function body_length(headers)
    if headers["transfer-encoding"] then
        return nil, "Transfer-Encoding is not supported; send a Content-Length", 501
    end
    local raw = headers["content-length"]
    if raw == nil then return 0 end
    if not raw:match("^%d+$") then return nil, "invalid Content-Length", 400 end
    local digits = raw:gsub("^0+", "")
    if #digits > 15 or (tonumber(digits) or 0) > MAX_BODY then
        return nil, string.format("body too large (max %d bytes)", MAX_BODY), 413
    end
    return tonumber(digits) or 0
end

-- Reads the request line and headers. The body is left for read_body, so a
-- caller can authenticate before buffering it.
function M.read_head(reactor, sock)
    sock:settimeout(0)
    local deadline = socket.gettime() + HEADER_DEADLINE
    local buf = ""
    local sep
    while true do
        sep = buf:find("\r\n\r\n", 1, true)
        if (sep or #buf) > MAX_HEADERS then return nil, "headers too large", 431 end
        if sep then break end
        local data, err, status = read_some(reactor, sock, 8192, deadline)
        if not data then return nil, err, status end
        buf = buf .. data
    end

    local first_line, rest = (buf:sub(1, sep + 1)):match("^([^\r\n]*)\r\n(.*)$")
    local method, path = (first_line or ""):match("^(%u+) (%S+) HTTP/1%.[01]$")
    if not method then return nil, "malformed request line", 400 end

    local headers, herr = parse_headers(rest)
    if not headers then return nil, herr, 400 end

    local length, lerr, lstatus = body_length(headers)
    if not length then return nil, lerr, lstatus end

    return { method = method, path = path, headers = headers, body = "",
             content_length = length, buffered = buf:sub(sep + 4) }
end

function M.read_body(reactor, sock, req)
    local want = req.content_length
    local parts, have = { req.buffered }, #req.buffered
    local deadline = socket.gettime() + BODY_DEADLINE
    while have < want do
        local data, err, status = read_some(reactor, sock, want - have, deadline)
        if not data then return nil, err, status end
        parts[#parts + 1] = data
        have = have + #data
    end
    req.body = table.concat(parts):sub(1, want)
    req.buffered = nil
    return req
end

function M.read_request(reactor, sock)
    local req, err, status = M.read_head(reactor, sock)
    if not req then return nil, err, status end
    return M.read_body(reactor, sock, req)
end

function M.write_response(reactor, sock, status, content_type, body)
    body = body or ""
    local response = string.format(
        "HTTP/1.1 %d %s\r\n" ..
        "Content-Type: %s\r\n" ..
        "Content-Length: %d\r\n" ..
        "Connection: close\r\n" ..
        "Cache-Control: no-store\r\n" ..
        "%s\r\n%s",
        status, STATUS[status] or "Status", content_type, #body,
        status == 401 and "WWW-Authenticate: Bearer realm=\"moonmq-gateway\"\r\n" or "",
        body)
    return reactor:send_all(sock, response, socket.gettime() + WRITE_DEADLINE)
end

-- Discards what the peer is still sending, within bounds, before a close.
function M.linger(reactor, sock)
    if type(sock.shutdown) == "function" then sock:shutdown("send") end
    local deadline = socket.gettime() + LINGER_DEADLINE
    local seen = 0
    while seen < LINGER_BYTES do
        local data = read_some(reactor, sock, 8192, deadline)
        if not data then return end
        seen = seen + #data
    end
end

function M.json(status, tbl)
    return status, "application/json", json.encode(tbl) .. "\n"
end

function M.error(status, msg)
    return M.json(status, { error = msg })
end

return M
