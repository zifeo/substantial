local prices = require("prices")

return function(host: Host, input: any)
  local total: string = prices.total(2)
  return prices.missing(total)
end
