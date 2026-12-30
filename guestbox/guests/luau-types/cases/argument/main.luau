return function(host: Host, input: { order: string })
  return host:charge(input.order, "many")
end
