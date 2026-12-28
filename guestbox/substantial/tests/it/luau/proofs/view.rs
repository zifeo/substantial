//! Followed change by change.

use super::*;

/// The events of each run of a chain, as a viewer keeps them.
#[derive(Default, PartialEq, Debug)]
struct View(Vec<(String, Vec<HistoryEvent>)>);

impl View {
    fn apply(&mut self, change: Change, run_of: impl Fn(&HistoryEvent) -> String) {
        match change {
            Change::Event(e) => {
                let run = run_of(&e);
                match self.0.last_mut() {
                    Some((last, events)) if *last == run => events.push(e),
                    _ => self.0.push((run, vec![e])),
                }
            }
            Change::Rewound { run, history } => {
                self.0.pop();
                self.0.push((run, history));
            }
        }
    }
}

#[tokio::test]
async fn a_view_built_change_by_change_is_the_one_built_at_once() {
    let (env, ran) = (opened().await, Ran::default());
    serve(&env, &ran);
    let run = env.start(&search(&ran), json!({ "turns": 3 }));
    let run = run.id("r").await.unwrap();
    let (mut view, mut cursor) = (View::default(), None::<String>);
    let mut follow = async |view: &mut View| {
        let changes = run.changes(cursor.as_deref()).await.unwrap();
        assert_eq!(changes.gap, None);
        for change in changes.items {
            view.apply(change, |e| e.run.clone());
        }
        cursor = Some(changes.cursor);
    };
    env.settle().await.unwrap();
    for turn in 1..=3 {
        for step in 0..4 {
            follow(&mut view).await;
            moves(&env, turn, step).await;
        }
    }
    follow(&mut view).await;
    assert_eq!(run.status().await.unwrap(), RunStatus::Completed);
    // Reset to its tenth event, the last run plays its end again.
    let kept = 10;
    run.retry().keep(kept).await.unwrap();
    env.settle().await.unwrap();
    follow(&mut view).await;
    let mut whole = View::default();
    for change in run.changes(None).await.unwrap().items {
        whole.apply(change, |e| e.run.clone());
    }
    assert_eq!(view, whole);
    let (_, last) = view.0.last().unwrap();
    let history = run.history().await.unwrap();
    assert_eq!(last[..kept as usize], history[..kept as usize]);
    let own: Vec<_> = view.0.iter().flat_map(|(_, e)| e.clone()).collect();
    assert!(own.ends_with(&history[kept as usize..]));
    assert_eq!(
        view.0
            .iter()
            .filter(|(_, e)| e.iter().any(|e| e.kind == "continued"))
            .count(),
        2
    );
}
