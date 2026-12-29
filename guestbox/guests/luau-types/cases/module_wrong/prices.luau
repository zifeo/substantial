local prices = {}

function prices.total(n: number): number
  return n * 2
end

function prices.tax(n: number): number
  return "a fifth"
end

return prices
