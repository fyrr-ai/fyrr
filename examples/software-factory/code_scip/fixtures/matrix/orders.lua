local function retry(n) end
local function run(svc)
    -- π 🧪
    retry(1)
    svc:retry(2)
end
