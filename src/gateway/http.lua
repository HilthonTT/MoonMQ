-- HTTP/1.1 request parsing and response writing for the gateway.
local socket = require("socket")
local json   = require("dkjson")

local M = {}

local READ_DEADLINE  = 30
local WRITE_DEADLINE = 30
local MAX_HEADERS = 16 * 1024
local MAX_BODY = 16 * 1024 * 1024

local STATUS = {
    [200] = "OK", [201] = "Created", [204] = "No Content",
    [400] = "Bad Request", [401] = "Unauthorized", [404] = "Not Found",
    [405] = "Method Not Allowed", [413] = "Payload Too Large",
    [500] = "Internal Server Error", [502] = "Bad Gateway",
    [503] = "Service Unavailable",
}

function M.read_request(reactor, sock)
    sock:settimeout(0)
    local deadline = socket.gettime() + READ_DEADLINE
    local buf = ""

    while not buf:find("\r\n\r\n", 1, true) do
        if #buf > MAX_HEADERS then return nil, "headers too large" end
        local chunk, err, partial = sock:receive(8192)
        if chunk then
            buf = buf .. chunk
        elseif partial and #partial > 0 then
            buf = buf .. partial
        end
        if buf:find("\r\n\r\n", 1, true) then break end
        if err == "timeout" then
            if socket.gettime() > deadline then return nil, "read deadline" end
            reactor:wait_readable(sock)
        elseif err == "closed" then
            return nil, "peer closed"
        elseif err then
            return nil, err
        end
    end

    local sep = buf:find("\r\n\r\n", 1, true)
    local head = buf:sub(1, sep - 1)
    local initial = buf:sub(sep + 4)

    local first_line, rest = head:match("^([^\r\n]+)\r\n(.*)$")
    if not first_line then return nil, "bad request line" end

    local method, path, _version = first_line:match("^(%S+)%s+(%S+)%s+(%S+)$")
    if not method then return nil, "malformed request line" end

    local headers = {}
    for line in (rest .. "\r\n"):gmatch("([^\r\n]+)\r\n") do
        local k, v = line:match("^([^:]+):%s*(.*)$")
        if k then headers[k:lower()] = v end
    end

    local cl = tonumber(headers["content-length"] or "0") or 0
    if cl > MAX_BODY then return nil, "body too large" end
    local parts = { initial }
    local have = #initial
    while have < cl do
        local chunk, err, partial = sock:receive(cl - have)
        local piece = chunk or partial
        if piece and #piece > 0 then
            parts[#parts + 1] = piece
            have = have + #piece
        end
        if have >= cl then break end
        if err == "timeout" then
            if socket.gettime() > deadline then return nil, "body read deadline" end
            reactor:wait_readable(sock)
        elseif err == "closed" then
            return nil, "peer closed mid-body"
        elseif err then
            return nil, err
        end
    end

    local body = table.concat(parts)

    return { method = method, path = path, headers = headers, body = body }
end

function M.write_response(reactor, sock, status, content_type, body)
    body = body or ""
    local response = string.format(
        "HTTP/1.1 %d %s\r\n" ..
        "Content-Type: %s\r\n" ..
        "Content-Length: %d\r\n" ..
        "Connection: close\r\n" ..
        "Cache-Control: no-store\r\n" ..
        "\r\n%s",
        status, STATUS[status] or "Status", content_type, #body, body)
    reactor:send_all(sock, response, socket.gettime() + WRITE_DEADLINE)
end

function M.json(status, tbl)
    return status, "application/json", json.encode(tbl) .. "\n"
end

function M.error(status, msg)
    return M.json(status, { error = msg })
end

return M
