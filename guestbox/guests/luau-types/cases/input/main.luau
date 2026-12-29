return function(host: Host, input: { order: string })
  return host:charge(input.ordre, 1)
end
