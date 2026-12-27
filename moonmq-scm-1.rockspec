rockspec_format = "3.0"
package = "moonmq"
version = "scm-1"

source = { url = "git+https://github.com/HilthonTT/MoonMQ.git" }

description = {
    summary  = "A log-structured, partitioned message broker written in Lua",
    homepage = "https://hilthontt.github.io/MoonMQ/",
    license  = "MIT",
}

-- The one list of runtime dependencies: `make deps`, CI and the Dockerfile all
-- install from it with `luarocks install --only-deps`. Exact versions, because
-- Dependabot cannot see LuaRocks and an unpinned rock breaks builds silently.
dependencies = {
    "lua == 5.4",
    "luasocket == 3.1.0-1",   -- TCP
    "dkjson == 2.11-1",       -- appsettings.json, inter-broker bodies
    "luaposix == 39-1",       -- fsync, signals, syscall file I/O
    "lua-zlib == 1.4-0",      -- gzip and native CRC-32
    "luaossl == 20260910-0",  -- native PBKDF2
    "luasec == 1.3.2-1",      -- TLS
}

-- Runs from a checkout; the rockspec only carries metadata and dependencies.
build = { type = "none" }
