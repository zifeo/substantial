export type Host = {
  charge: (self: Host, order: string, amount: number) -> string,
  each: <S>(self: Host, first: S) -> () -> S,
  notes: { string },
}

declare function refuse(message: string): never
