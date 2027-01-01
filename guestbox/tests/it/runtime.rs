use crate::common::{LIMITS, guest};
use guestbox::{End, Runtime, Script, Session, World};
use serde_json::{Value, json};

fn exercise<R: Runtime<Environment = World>>(runtime: &R) -> Result<(), R::Error> {
    let script = Script {
        name: "run.js",
        source: "export default async (h, n) => n + await h.read() + Date.now()",
        input: &json!(40),
        calls: &["read"],
        modules: Default::default(),
    };
    let (mut live, first) = runtime.start(&script, LIMITS, World::default())?;
    assert!(live.again(&Value::Null)?.is_none());
    live.set_time(std::time::UNIX_EPOCH + std::time::Duration::from_millis(7));
    let done = live.answer_within(first.calls[0].id, Ok(json!(2)))?;
    assert!(matches!(done.end, Some(End::Done(n)) if n == 49));
    let second = live.again(&json!(20))?.unwrap();
    live.set_time(std::time::UNIX_EPOCH);
    let done = live.answer(second.calls[0].id, Ok(json!(1)))?;
    assert!(matches!(done.end, Some(End::Done(n)) if n == 21));
    Ok(())
}

#[test]
fn native_guest_implements_the_turn_protocol() {
    exercise(guest("javascript")).unwrap();
}
