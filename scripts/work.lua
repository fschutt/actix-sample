-- ==============================================================================
-- `wrk` workload script for the VM Allocation Service
-- ==============================================================================
-- This script generates a mixed workload:
--   - 70% GET /allocation?username=... (Reads)
--   - 25% POST /buy                    (Writes)
--   -  5% POST /sell                    (Writes)
--
-- It generates random usernames, volumes, and prices for each request.
-- ==============================================================================

-- This function is called once per thread to initialize.
request_count = 0
math.randomseed(os.time())

-- This function is called for every single request wrk makes.
request = function()
  request_count = request_count + 1
  local user_id = math.random(1, 500) -- Simulate 500 unique users
  local username = "user_" .. user_id
  
  local path
  local headers = {}
  local body = nil
  local method = "GET"

  local dice_roll = math.random() -- Get a random number between 0.0 and 1.0

  if dice_roll < 0.70 then
    -- 70% of requests are to check allocations
    path = "/allocation?username=" .. username
    
  elseif dice_roll < 0.95 then
    -- 25% of requests are to buy (0.70 to 0.95)
    method = "POST"
    path = "/buy"
    headers["Content-Type"] = "application/json"
    
    local volume = math.random(10, 200)
    local price = math.random(1, 10)
    body = string.format('{"username":"%s","volume":%d,"price":%d}', username, volume, price)
    
  else
    -- 5% of requests are to sell
    method = "POST"
    path = "/sell"
    headers["Content-Type"] = "application/json"
    
    local volume = math.random(100, 500)
    body = string.format('{"volume":%d}', volume)
  end

  return wrk.format(method, path, headers, body)
end