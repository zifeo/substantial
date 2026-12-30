return function(host: Host, input: any)
  for state in host:each({ turn = 0, notes = {} :: { string } }) do
    state.turn += 1
    table.insert(state.notes, state.turn)
    if state.turn == 3 then
      return state.notes
    end
  end
  return host.notes
end
