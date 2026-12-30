type Order = { order: string, amount: number }

return function(host: Host, input: Order)
  if input.amount < 0 then
    refuse("a negative amount")
  end
  return { paid = host:charge(input.order, input.amount) }
end
