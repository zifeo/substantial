type Paid = { kind: "paid", by: string }
type Refused = { kind: "refused", why: string }

return function(_: Host, ended: Paid | Refused): string
  if ended.kind == "paid" then
    return ended.why
  end
  return ended.why
end
