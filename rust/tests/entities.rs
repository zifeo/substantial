use serde::{Deserialize, Serialize};
use substantial::{Error, Result, Substantial, entity};

#[derive(Serialize, Deserialize, Default)]
struct Counter {
    total: i64,
}

fn add(s: &mut Counter, n: &i64) -> Result<i64> {
    s.total += n;
    Ok(s.total)
}

#[tokio::test]
async fn commands_and_replies_survive_later_commits_and_restart() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("file://{}", dir.path().display());
    let definition = entity("counter", substantial::Lifetime::FOREVER, Counter::default)?;
    {
        let sub = Substantial::create(&url).await?;
        let counter = sub.entity(&definition, "repo")?;
        assert_eq!(counter.query(|s| s.total).await?, 0);
        assert_eq!(counter.with_id("first")?.command("add", 2, add).await?, 2);
        for _ in 0..34 {
            counter.command("add", 1, add).await?;
        }
    }
    let sub = Substantial::open(url).await?;
    let c = sub.entity(&definition, "repo")?;
    let first = c.with_id("first")?;
    assert_eq!(first.command("add", 2, add).await?, 2);
    assert!(matches!(
        first.command("add", 3, add).await,
        Err(Error::InvalidArgument(_))
    ));
    assert!(matches!(
        first.command("other", 2, add).await,
        Err(Error::InvalidArgument(_))
    ));
    let error = c
        .command("bad", (), |s, _| {
            s.total = 0;
            Ok(f64::NAN)
        })
        .await;
    assert!(error.is_err());
    assert_eq!(c.query(|s| s.total).await?, 36);
    assert!(sub.entity(&definition, "../b").is_err());
    Ok(())
}

#[tokio::test]
async fn every_acknowledged_receipt_remains_readable_inside_its_head() -> Result<()> {
    let sub = Substantial::create("memory://entity-depth").await?;
    let c = sub.entity(
        &entity("counter", substantial::Lifetime::FOREVER, Counter::default)?,
        "nested",
    )?;
    let value = (0..124).fold(serde_json::Value::Null, |v, _| {
        serde_json::Value::Array(vec![v])
    });
    c.command("accept", &value, |s, _| {
        s.total = 1;
        Ok(())
    })
    .await?;
    let deeper = serde_json::Value::Array(vec![value]);
    let attempted = c
        .command("accept", deeper, |s, _| {
            s.total = 2;
            Ok(())
        })
        .await;
    assert_eq!(c.query(|s| s.total).await?, 1);
    assert!(matches!(attempted, Err(Error::InvalidArgument(_))));
    Ok(())
}

#[tokio::test]
async fn two_clients_have_one_commit_order_per_key() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("file://{}", dir.path().display());
    let def = entity("counter", substantial::Lifetime::FOREVER, Counter::default)?;
    let a = Substantial::create(&url).await?;
    let b = Substantial::open(url).await?;
    let x = a.entity(&def, "a")?;
    let y = b.entity(&def, "a")?;
    let (x1, y1) = (x.with_id("same")?, y.with_id("same")?);
    let (l, r) = tokio::try_join!(x1.command("add", 1, add), y1.command("add", 1, add))?;
    assert_eq!((l, r), (1, 1));
    let (l, r) = tokio::try_join!(x.command("add", 1, add), y.command("add", 1, add))?;
    assert_eq!((l.min(r), l.max(r)), (2, 3));
    assert_eq!(x.query(|s| s.total).await?, 3);
    assert_eq!(b.entity(&def, "b")?.query(|s| s.total).await?, 0);
    Ok(())
}

#[cfg(feature = "s3")]
#[tokio::test]
#[ignore = "run via dev/cross/entity-cost.mjs with a fresh S3 namespace"]
async fn entity_s3() -> Result<()> {
    use substantial::{Credentials, Observed, Prices};
    let url = std::env::var("SUBSTANTIAL_ENTITY_TEST_URL").unwrap();
    let sub = Substantial::open(url)
        .credentials(Credentials::Env)
        .prices(Prices::named("aws-s3-standard-us-east-1-2026-11-09")?)
        .observe(|event| {
            if let Observed::StoreOp(op) = event {
                println!(
                    "op {} {} {}",
                    op.op,
                    op.attempts,
                    op.cost.as_ref().unwrap().nano
                );
            }
        })
        .await?;
    let def = entity("counter", substantial::Lifetime::FOREVER, Counter::default)?;
    let c = sub.entity(&def, "shared")?;
    println!("phase read");
    assert_eq!(c.query(|s| s.total).await?, 1);
    println!("phase replay");
    assert_eq!(c.with_id("ts")?.command("add", 1, add).await?, 1);
    println!("phase write");
    assert_eq!(c.with_id("rust")?.command("add", 2, add).await?, 3);
    println!("phase end");
    let bounded = entity("counter", substantial::Lifetime::STANDARD, Counter::default)?;
    let request = std::env::var("SUBSTANTIAL_ENTITY_REQUEST").unwrap();
    let guarded = sub
        .entity(&bounded, "bounded")?
        .if_revision(0)?
        .with_id(&request)?;
    assert_eq!(guarded.command("add", 11, add).await?, 11);
    Ok(())
}

#[tokio::test]
async fn revision_and_closure_survive_retries() -> Result<()> {
    let sub = Substantial::create("memory://guarded").await?;
    for lifetime in [
        substantial::Lifetime::STANDARD,
        substantial::Lifetime::FOREVER,
    ] {
        let def = entity("counter", lifetime, Counter::default)?;
        let c = sub.entity(
            &def,
            if lifetime == substantial::Lifetime::FOREVER {
                "one"
            } else {
                "two"
            },
        )?;
        if lifetime != substantial::Lifetime::FOREVER {
            assert!(matches!(
                c.with_id("1/old")?.command("add", 1, add).await,
                Err(Error::RequestExpired)
            ));
        }
        assert_eq!(c.snapshot().await?.revision, 0);
        c.command("add", 1, add).await?;
        let one = c
            .with_id(&substantial::entity_request_id())?
            .if_revision(1)?;
        assert_eq!(one.command("add", 2, add).await?, 3);
        assert!(matches!(
            c.if_revision(1)?.command("add", 1, add).await,
            Err(Error::RevisionConflict { actual: 2, .. })
        ));
        c.if_revision(2)?.close().await?;
        let snap = c.snapshot().await?;
        assert!(snap.closed);
        assert_eq!(snap.value.total, 3);
        assert_eq!(one.command("add", 2, add).await?, 3);
        assert!(matches!(
            c.command("add", 1, add).await,
            Err(Error::EntityClosed)
        ));
    }
    Ok(())
}

#[cfg(feature = "testing")]
#[tokio::test]
async fn a_retry_cannot_recreate_an_expired_entity_in_virtual_time() -> Result<()> {
    use chrono::{TimeZone, Utc};
    use substantial::{Lifetime, days, testing::Env};
    let env = Env::open(Utc.with_ymd_and_hms(1970, 1, 1, 0, 0, 0).unwrap()).await?;
    let definition = entity("managed", Lifetime::EPHEMERAL, Counter::default)?;
    let key = env.entity(&definition, "repo")?;
    let first = key.with_id(&env.entity_request_id())?.if_revision(0)?;
    assert!(matches!(
        key.with_id("00/id")?.command("add", 1, add).await,
        Err(Error::InvalidArgument(_))
    ));
    assert_eq!(first.command("add", 1, add).await?, 1);
    assert_eq!(first.command("add", 1, add).await?, 1);
    env.advance(days(1)).await?;
    assert!(key.snapshot().await?.closed);
    env.advance(days(1)).await?;
    assert!(matches!(
        first.command("add", 1, add).await,
        Err(Error::RequestExpired)
    ));
    assert_eq!(key.snapshot().await?.revision, 0);
    assert_eq!(key.command("add", 2, add).await?, 2);
    Ok(())
}
