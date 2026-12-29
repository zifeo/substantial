local prices = require("prices")

return function(host: Host, input: any)
  return host:charge("o1", prices.total(2))
end
