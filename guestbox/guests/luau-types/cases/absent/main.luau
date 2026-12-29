local function next_of(n: number?): number
  return n + 1
end

return function(host: Host)
  return next_of(nil)
end
