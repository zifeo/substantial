//! The values of the code come back as they were given, or are refused where they are given
//! (docs/decisions/values.md).

use std::time::Duration;

use serde_json::{Value, json, value::RawValue};
use substantial::{Context, Error, Preset, Substantial, Workflow};

mod common;
use common::LONG;

const DOUBLES: usize = 20_000;

#[tokio::test]
async fn numbers_in_preencoded_json_obey_the_same_bounds_as_typed_numbers() {
    let url = format!("memory://raw-{:x}", rand::random::<u64>());
    let sub = Substantial::create(url).await.unwrap();
    let echo = Workflow::new("echo", |_: Context, input: Value| async move { Ok(input) });
    let run = sub.start(&echo, ()).await.unwrap();
    // A serde_json::Number also serializes through a string with arbitrary_precision.
    let big = json!({"n": [9_007_199_254_740_993_u64]});
    assert!(matches!(
        run.send("n", &big).await,
        Err(Error::InvalidArgument(_))
    ));
    for n in [
        "9007199254740992",
        "-9007199254740993",
        "18446744073709551616",
        "1e999",
    ] {
        let raw = RawValue::from_string(format!(r#"{{"n":[{{"x":{n}}}]}}"#)).unwrap();
        let result = run.send("n", [&raw]).await;
        assert!(
            matches!(result, Err(Error::InvalidArgument(_))),
            "{n}: {result:?}"
        );
        assert!(
            matches!(sub.start(&echo, &raw).await, Err(Error::InvalidArgument(_))),
            "{n}"
        );
    }
    // A non-canonical double retains its exponent. An input would turn it into a large integer.
    let large = RawValue::from_string(r#"{"n":1e16}"#.into()).unwrap();
    run.send("n", &large).await.unwrap();
    assert!(matches!(
        sub.start(&echo, &large).await,
        Err(Error::InvalidArgument(_))
    ));
    let safe = RawValue::from_string(
        r#"{"9007199254740992":["a\"9007199254740993\\",9007199254740991,-9007199254740991,1e+21]}"#.into(),
    ).unwrap();
    run.send("n", &safe).await.unwrap();
    sub.start(&echo, &safe).await.unwrap();
}

/// Doubles of every magnitude, from random bits, then of the magnitudes code handles most; the
/// first is one that a parser off by one unit in the last place reads as its neighbor.
fn doubles() -> Vec<f64> {
    let mut found = vec![
        12.393315929284107,
        5e-324,
        f64::MAX,
        f64::MIN_POSITIVE,
        -0.0,
    ];
    while found.len() < DOUBLES {
        let any = f64::from_bits(rand::random());
        if any.is_finite() {
            found.push(any);
        }
        found.push(rand::random::<f64>() * 100.0);
    }
    found
}

/// Those of `got` whose bits are not those of `given`.
#[track_caller]
fn same(what: &str, given: &[f64], got: &[f64]) {
    assert_eq!(given.len(), got.len(), "{what}");
    let changed: Vec<_> = (given.iter().zip(got))
        .filter(|(a, b)| a.to_bits() != b.to_bits())
        .collect();
    assert!(
        changed.is_empty(),
        "{what}: {} of {} doubles changed, {:?}",
        changed.len(),
        given.len(),
        changed.first()
    );
}

fn floats(value: &Value) -> Vec<f64> {
    let list = value.as_array().expect("a list");
    list.iter().map(|v| v.as_f64().expect("a double")).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_double_comes_back_with_the_same_bits() {
    let url = format!("memory://doubles-{:x}", rand::random::<u64>());
    let sub = Substantial::create(url).await.unwrap();
    // A canonical input has no negative zero, and none past 2^53 written as an integer.
    let inputs: Vec<f64> = doubles()
        .into_iter()
        .filter(|v| *v != 0.0 && !(9007199254740992.0..1e21).contains(&v.abs()))
        .collect();
    let given = doubles();
    let child = Workflow::new("child", |_: Context, input: Value| async move {
        Ok(input["x"].clone())
    });
    let (stepped, kid) = (given.clone(), child.clone());
    let echo = Workflow::new("echo", move |c: Context, input: Value| {
        let (stepped, kid) = (stepped.clone(), kid.clone());
        async move {
            let message: Vec<f64> = c.receive("doubles").await?;
            c.publish("typed", &message)?;
            c.publish("json", json!(message))?;
            let value = stepped.clone();
            let step: Vec<f64> = c
                .step("give", move || {
                    let value = value.clone();
                    async move { Ok::<_, Error>(value) }
                })
                .await?;
            let child = c
                .start(&kid, json!({"x": input["x"]}))
                .await?
                .result()
                .await?;
            Ok(json!({"input": input["x"], "message": message, "step": step, "child": child}))
        }
    });
    let run = sub.start(&echo, json!({"x": inputs})).await.unwrap();
    run.send("doubles", &given).await.unwrap();
    let worker = (sub.worker((echo, child)).preset(Preset::Script))
        .start()
        .unwrap();
    // § e1dc4dar4.b@tvcx3
    let result = run.result().timeout(LONG).await.unwrap();
    same("message", &given, &floats(&result["message"]));
    same("step", &given, &floats(&result["step"]));
    same("input", &inputs, &floats(&result["input"]));
    same("child", &inputs, &floats(&result["child"]));
    let typed: Vec<f64> = run.read("typed").await.unwrap().unwrap();
    same("published", &given, &typed);
    let read: Value = run.read("json").await.unwrap().unwrap();
    same("published JSON", &given, &floats(&read));
    // What the core reads and writes again itself.
    let history = run.history().await.unwrap();
    let of = |kind: &str, field: &str| {
        let event = history
            .iter()
            .find(|e| e.kind == kind && !e.data[field].is_null());
        floats(
            &event
                .unwrap_or_else(|| panic!("a {kind}: {history:?}"))
                .data[field],
        )
    };
    same("history's step", &given, &of("step", "value"));
    worker.shutdown().await.unwrap();
}

/// The canonical JSON of 1e16 is an integer past 2^53 - 1, which no host writes again: the run
/// that read it would block at its first call that carries it on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_input_whose_double_is_written_as_an_integer_past_2_53_is_refused() {
    let url = format!("memory://large-{:x}", rand::random::<u64>());
    let sub = Substantial::create(url).await.unwrap();
    let echo = Workflow::new("echo", |_: Context, input: Value| async move { Ok(input) });
    let worker = (sub.worker(echo.clone()).preset(Preset::Script))
        .start()
        .unwrap();
    // § aaev3rs1q.d@ax4b2
    for x in [1e16, -1e16, 9007199254740992.0, 9.99e20] {
        match sub.start(&echo, json!({"x": [x]})).await {
            Err(Error::InvalidArgument(m)) => assert!(m.contains("2^53 - 1"), "{m}"),
            Err(e) => panic!("{x}: {e:?}"),
            Ok(run) => panic!(
                "{x} accepted, then {:?}",
                run.result().timeout(Duration::from_secs(3)).await
            ),
        }
    }
    // § end aaev3rs1q.d
    // The largest integer, and a double its canonical JSON writes with an exponent.
    for x in [9007199254740991.0, 1e21, -1e300] {
        let run = sub.start(&echo, json!({"x": [x]})).await.unwrap();
        let back = run.result().timeout(LONG).await.unwrap();
        same("input", &[x], &floats(&back["x"]));
    }
    worker.shutdown().await.unwrap();
}
