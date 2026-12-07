//! The casino: a bet of [`MIN_BET_SATS`] up to [`MAX_BET_PERCENT`]% of the
//! pot goes into the pot, and the moment it is paid it has a
//! [`WIN_PERCENT`]% chance of winning twice the bet back from the pot. A
//! bet the pot can no longer cover by then, as others won meanwhile, is
//! owed back instead of drawn. A prize is owed to the session that won it until
//! its wallet answers an `invoicerequest` and the payment goes through, so
//! a winner who left, or whose payment failed, claims it later.

use crate::cop::{
    min_invoice_sats, pay_invoice, request_invoice, request_payment, unpayable, Flow, Icon, Out,
    Service, Sessions,
};
use crate::history::{utc, Deed, Entry, History, Log};
use async_trait::async_trait;
use cassis_core::{unix_now, Invoice};
use hypereffect::vtree::{self, badge, button, card, column, input, list, notice, row, text};
use hypereffect::{Action, Handler};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use tokio::sync::broadcast;
use tracing::{info, warn};

const MIN_BET_SATS: u64 = 10;
const MAX_BET_PERCENT: u64 = 49;
const WIN_PERCENT: u64 = 49;
/// How many of the latest bets and prizes of every session the page shows.
const SHOWN_ENTRIES: usize = 30;

/// What `casino.json` holds.
#[derive(Default, Serialize, Deserialize)]
struct Saved {
    pot: u64,
    #[serde(alias = "tickets")]
    bets: u64,
    wins: u64,
    /// Prizes not paid yet, by session token.
    owed: BTreeMap<String, u64>,
}

pub struct Casino {
    node: cassis_wallet::Node,
    path: PathBuf,
    saved: Mutex<Saved>,
    changed: broadcast::Sender<()>,
    history: History,
    /// What [`History::latest`] last said, as every flow shows it.
    latest: Mutex<Vec<Entry>>,
    sessions: Sessions<State>,
}

/// What became of a paid bet.
enum Outcome {
    Lost,
    /// Won this many sats, now owed.
    Won(u64),
    /// The pot could not cover it anymore, so the bet is owed back.
    Refunded,
}

impl Casino {
    pub fn new(
        node: cassis_wallet::Node,
        path: PathBuf,
        history: History,
    ) -> Result<Arc<Self>, String> {
        let saved = match std::fs::read(&path) {
            Ok(bytes) => {
                serde_json::from_slice(&bytes).map_err(|e| format!("{}: {e}", path.display()))?
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Saved::default(),
            Err(error) => return Err(format!("read {}: {error}", path.display())),
        };
        Ok(Arc::new(Self {
            node,
            path,
            saved: Mutex::new(saved),
            changed: broadcast::channel(16).0,
            sessions: Sessions::new(history.clone(), "casino"),
            latest: Mutex::new(history.latest("casino", SHOWN_ENTRIES)),
            history,
        }))
    }

    /// Draw every flow again, as for a change of the networks that pay.
    pub fn refresh(&self) {
        let _ = self.changed.send(());
    }

    /// Fires when the pot or a prize changes.
    pub fn subscribe(&self) -> broadcast::Receiver<()> {
        self.changed.subscribe()
    }

    /// The pot, and the bets and wins ever.
    pub fn totals(&self) -> (u64, u64, u64) {
        let saved = self.saved();
        (saved.pot, saved.bets, saved.wins)
    }

    /// Add `sats` the operator put in to the pot, so there is something to
    /// bet against.
    pub fn fund(&self, sats: u64) {
        self.change(|saved| saved.pot += sats);
    }

    /// The prizes not paid yet, by session, the biggest first.
    pub fn prizes_owed(&self) -> Vec<(String, u64)> {
        let mut owed: Vec<_> = self
            .saved()
            .owed
            .iter()
            .map(|(k, v)| (k.clone(), *v))
            .collect();
        owed.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        owed
    }

    /// Read the latest bets and prizes again, after one was recorded, and
    /// draw every flow with them.
    fn recorded(&self) {
        let latest = self.history.latest("casino", SHOWN_ENTRIES);
        *self.latest.lock().unwrap_or_else(|e| e.into_inner()) = latest;
        let _ = self.changed.send(());
    }

    fn saved(&self) -> std::sync::MutexGuard<'_, Saved> {
        self.saved.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn pot(&self) -> u64 {
        self.saved().pot
    }

    fn owed(&self, session: &str) -> u64 {
        self.saved().owed.get(session).copied().unwrap_or(0)
    }

    /// Put a paid bet of `session` in the pot and draw it. A prize, or a
    /// bet refunded, is then owed to `session`.
    fn draw(&self, session: &str, bet: u64) -> Outcome {
        let won = roll() < WIN_PERCENT;
        let mut outcome = Outcome::Lost;
        self.change(|saved| {
            if bet > max_bet(saved.pot) {
                *saved.owed.entry(session.to_string()).or_default() += bet;
                outcome = Outcome::Refunded;
                return;
            }
            saved.pot += bet;
            saved.bets += 1;
            if won {
                let sats = bet * 2;
                saved.pot -= sats;
                saved.wins += 1;
                *saved.owed.entry(session.to_string()).or_default() += sats;
                outcome = Outcome::Won(sats);
            }
        });
        outcome
    }

    /// Take what is owed to `session` if it is exactly `sats`, to pay it.
    fn take(&self, session: &str, sats: u64) -> bool {
        let mut taken = false;
        self.change(|saved| {
            if saved.owed.get(session) == Some(&sats) {
                saved.owed.remove(session);
                taken = true;
            }
        });
        taken
    }

    /// Owe back what [`Casino::take`] took, as it was not paid.
    fn give_back(&self, session: &str, sats: u64) {
        self.change(|saved| *saved.owed.entry(session.to_string()).or_default() += sats);
    }

    fn change(&self, change: impl FnOnce(&mut Saved)) {
        let mut saved = self.saved();
        change(&mut saved);
        let json = serde_json::to_vec(&*saved).expect("serialize the casino");
        // Save while the lock is still held, so concurrent changes cannot
        // write their snapshots out of order through the same temp file.
        let tmp = self.path.with_extension("tmp");
        if let Err(error) =
            std::fs::write(&tmp, json).and_then(|_| std::fs::rename(&tmp, &self.path))
        {
            tracing::error!("save {}: {error}", self.path.display());
        }
        drop(saved);
        let _ = self.changed.send(());
    }
}

/// The most a bet may be against a pot of `pot` sats.
fn max_bet(pot: u64) -> u64 {
    pot * MAX_BET_PERCENT / 100
}

/// The smallest bet, as invoices start at `min` sats ([`min_invoice_sats`]).
fn min_bet(min: Option<u64>) -> u64 {
    min.unwrap_or(0).max(MIN_BET_SATS)
}

/// What stands for the session `token` where every session sees it: not
/// the token, which claims its prizes.
fn nickname(token: &str) -> String {
    Sha256::digest(token.as_bytes())[..4]
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// A uniform number below 100.
fn roll() -> u64 {
    let mut bytes = [0; 8];
    getrandom::fill(&mut bytes).expect("the system has randomness");
    // 2^64 is not a multiple of 100, but the bias is below 1 in 10^17.
    u64::from_le_bytes(bytes) % 100
}

#[async_trait]
impl Service for Casino {
    fn name(&self) -> &'static str {
        "Casino"
    }

    fn description(&self) -> &'static str {
        "Bet up to 49% of the pot, 49% chance to double it"
    }

    fn icon(&self) -> Icon {
        Icon {
            top: "#69db7c",
            bottom: "#2b8a3e",
            shapes: "\
                <rect x=\"24\" y=\"18\" width=\"42\" height=\"12\" rx=\"6\" fill=\"#ffd43b\"/>\
                <rect x=\"14\" y=\"27\" width=\"62\" height=\"52\" rx=\"10\" fill=\"#fff\"/>\
                <rect x=\"20\" y=\"37\" width=\"50\" height=\"28\" rx=\"5\" fill=\"#343a40\"/>\
                <g fill=\"#f8f9fa\"><rect x=\"23\" y=\"40\" width=\"13.3\" height=\"22\" rx=\"3\"/>\
                <rect x=\"38.3\" y=\"40\" width=\"13.3\" height=\"22\" rx=\"3\"/>\
                <rect x=\"53.6\" y=\"40\" width=\"13.3\" height=\"22\" rx=\"3\"/></g>\
                <path d=\"M25.5 45.5h8.3l-5 11M40.8 45.5h8.3l-5 11M56.1 45.5h8.3l-5 11\" fill=\"none\" \
                stroke=\"#e03131\" stroke-width=\"3.2\" stroke-linecap=\"round\" stroke-linejoin=\"round\"/>\
                <rect x=\"26\" y=\"69\" width=\"38\" height=\"5\" rx=\"2.5\" fill=\"#ced4da\"/>\
                <path d=\"M76 62h6V34\" fill=\"none\" stroke=\"#fff\" stroke-width=\"4.5\" \
                stroke-linecap=\"round\" stroke-linejoin=\"round\"/>\
                <circle cx=\"82\" cy=\"29\" r=\"6.5\" fill=\"#ff6b6b\"/>",
        }
    }

    fn preview(&self) -> String {
        let saved = self.saved();
        format!(
            "<h2>Pot: {} sats</h2><p class=\"muted\">{} bet(s), {} win(s).</p>",
            saved.pot, saved.bets, saved.wins
        )
    }

    async fn open(
        self: Arc<Self>,
        session: String,
        _client: String,
        force_resume: bool,
        out: Out,
    ) -> Result<Option<Arc<dyn Flow>>, String> {
        let Some((state, log)) = self.sessions.open(session.clone(), force_resume) else {
            return Ok(None);
        };
        {
            // An invoice asked for on a connection that is gone never comes.
            let mut state = state.lock().unwrap_or_else(|e| e.into_inner());
            if state.asked.take().is_some() {
                state.status = Status::None;
            }
        }
        let flow = Arc::new(CasinoFlow {
            service: self.clone(),
            out: out.clone(),
            token: session,
            state,
            log,
        });
        flow.redraw().await?;
        let mut changed = self.changed.subscribe();
        let watcher = flow.clone();
        out.spawn(async move {
            while !matches!(
                changed.recv().await,
                Err(broadcast::error::RecvError::Closed)
            ) {
                if watcher.redraw().await.is_err() {
                    return;
                }
            }
        });
        Ok(Some(flow))
    }
}

/// What the player is told about their last bet or prize.
#[derive(Default)]
enum Status {
    #[default]
    None,
    Lost,
    /// Won this many sats, and is being asked for an invoice.
    Won(u64),
    /// The bet was refunded, and is being asked for an invoice.
    Refunded(u64),
    Sending,
    Paid(String),
    Error(String),
}

#[derive(Default)]
struct State {
    status: Status,
    /// What the invoice the wallet answers with must ask for.
    asked: Option<u64>,
}

struct CasinoFlow {
    service: Arc<Casino>,
    out: Out,
    /// The client's session token, which prizes are owed to.
    token: String,
    state: Arc<Mutex<State>>,
    log: Log,
}

impl CasinoFlow {
    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn set(&self, status: Status) {
        self.state().status = status;
    }

    async fn fail(&self, error: impl Into<String>) -> Result<(), String> {
        self.set(Status::Error(error.into()));
        self.redraw().await
    }

    /// Refuse to pay an invoice the wallet sent, logging why.
    async fn refuse(&self, reason: impl Into<String>) -> Result<(), String> {
        let reason = reason.into();
        warn!("casino: not paying an invoice: {reason}");
        self.fail(reason).await
    }

    async fn redraw(&self) -> Result<(), String> {
        let pot = self.service.pot();
        let owed = self.service.owed(&self.token);
        let min = min_invoice_sats(&self.service.node);
        let page = {
            let latest = self
                .service
                .latest
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            page(pot, owed, &self.state().status, min, &latest, &self.token)
        };
        self.out.redraw(page).await
    }
}

/// Ask the wallet of a flow for an invoice of the `sats` owed to it.
async fn claim(out: &Out, state: &Mutex<State>, sats: u64) -> Result<(), String> {
    state.lock().unwrap_or_else(|e| e.into_inner()).asked = Some(sats);
    request_invoice(out, sats, "Casino prize").await
}

#[async_trait]
impl Flow for CasinoFlow {
    async fn action(&self, action: Action) -> Result<(), String> {
        match action.name.as_str() {
            "play" => {
                let bet = match action.signal("casino.bet") {
                    Some(hypereffect::Value::String(text)) => text.trim().parse().ok(),
                    Some(hypereffect::Value::Number(number)) => number.as_u64(),
                    _ => None,
                };
                let min = min_invoice_sats(&self.service.node);
                if min.is_none() {
                    return self.fail("No networks open.").await;
                }
                let (min, max) = (min_bet(min), max_bet(self.service.pot()));
                if max < min {
                    return self.fail("The pot is too small to bet against.").await;
                }
                let Some(bet) = bet.filter(|bet| (min..=max).contains(bet)) else {
                    return self.fail(format!("Bet {min} to {max} sats.")).await;
                };
                self.set(Status::None);
                self.redraw().await?;
                let flow = (
                    self.service.clone(),
                    self.out.clone(),
                    self.token.clone(),
                    self.state.clone(),
                    self.log.clone(),
                );
                request_payment(
                    &self.service.node,
                    &self.out,
                    bet,
                    format!("Casino bet of {bet} sats"),
                    async move {
                        let (service, out, token, state, log) = flow;
                        let outcome = service.draw(&token, bet);
                        let status = match outcome {
                            Outcome::Lost => {
                                log.record(bet, Deed::Played { won: 0 });
                                Status::Lost
                            }
                            Outcome::Won(sats) => {
                                info!("casino: a bet of {bet} sats won {sats} sats");
                                log.record(bet, Deed::Played { won: sats });
                                Status::Won(sats)
                            }
                            Outcome::Refunded => {
                                info!("casino: refunding a bet of {bet} sats");
                                Status::Refunded(bet)
                            }
                        };
                        let owes = !matches!(status, Status::Lost);
                        state.lock().unwrap_or_else(|e| e.into_inner()).status = status;
                        if owes {
                            let owed = service.owed(&token);
                            if let Err(error) = claim(&out, &state, owed).await {
                                warn!("casino: ask for a prize invoice: {error}");
                            }
                        }
                        service.recorded();
                    },
                )
                .await
            }
            "claim" => {
                let owed = self.service.owed(&self.token);
                if owed == 0 {
                    return self.redraw().await;
                }
                self.set(Status::Won(owed));
                claim(&self.out, &self.state, owed).await?;
                self.redraw().await
            }
            other => {
                warn!("unknown action {other}");
                Ok(())
            }
        }
    }

    async fn invoice(&self, invoice: hypereffect::Value) -> Result<(), String> {
        let Some(sats) = self.state().asked.take() else {
            warn!("ignoring an invoice nobody asked for");
            return Ok(());
        };
        let invoice: Invoice = match serde_json::from_value(invoice) {
            Ok(invoice) => invoice,
            Err(error) => return self.refuse(format!("Invalid invoice: {error}")).await,
        };
        if let Err(error) = invoice.verify() {
            return self.refuse(format!("Invalid invoice: {error}")).await;
        }
        if invoice.body.amount_msat != sats * 1000 {
            return self.refuse("Invoice amount does not match.").await;
        }
        if invoice.body.expires_at <= unix_now() + 30 {
            return self.refuse("Invoice expires too soon.").await;
        }
        if !self.service.take(&self.token, sats) {
            return self.refuse("The prize changed, claim it again.").await;
        }
        self.set(Status::Sending);
        self.redraw().await?;
        info!("casino: paying a prize of {sats} sats");
        let paid = pay_invoice(&self.service.node, &invoice).await;
        match paid {
            Ok(()) => {
                self.log.record(sats, Deed::Won);
                self.set(Status::Paid(format!("Sent {sats} sats.")));
                self.service.recorded();
            }
            Err(error) => {
                warn!("casino: paying a prize failed: {error}");
                self.service.give_back(&self.token, sats);
                self.set(Status::Error(format!("Payment failed: {error}")));
            }
        }
        self.redraw().await
    }
}

fn page(
    pot: u64,
    owed: u64,
    status: &Status,
    min: Option<u64>,
    latest: &[Entry],
    token: &str,
) -> vtree::Node {
    let (min_bet, max_bet) = (min_bet(min), max_bet(pot));
    let unplayable = unpayable(min, min_bet).or_else(|| {
        (max_bet < min_bet).then(|| "The pot is too small to bet against.".to_string())
    });
    // The status is always a notice, so its type stays the same as it changes.
    let status = match status {
        Status::None => None,
        Status::Lost => Some(("info", "No luck this time.".to_string())),
        Status::Won(sats) => Some((
            "success",
            format!("You won {sats} sats! Waiting for invoice…"),
        )),
        Status::Refunded(sats) => Some((
            "info",
            format!("The pot changed and can no longer cover your bet, so {sats} sats come back to you. Waiting for invoice…"),
        )),
        Status::Sending => Some(("info", "Sending…".to_string())),
        Status::Paid(text) => Some(("success", text.clone())),
        Status::Error(text) => Some(("failure", text.clone())),
    };
    let claim = (owed > 0).then(|| {
        row("claim-row")
            .justify("between")
            .align("center")
            .wrap(true)
            .children([
                text("claim-hint").text(format!("{owed} sats are yours.")),
                button("claim")
                    .variant("primary")
                    .label(format!("Claim {owed} sats"))
                    .on_press(Handler::action("claim")),
            ])
    });
    column("page").children([
        column("heading").gap("none").children([
            text("title").variant("h1").text("Casino"),
            text("subtitle").variant("caption").text(format!(
                "Bet {MIN_BET_SATS} sats up to {MAX_BET_PERCENT}% of the pot, {WIN_PERCENT}% chance to double it"
            )),
        ]),
        card("pot")
            .title(format!("Pot: {pot} sats"))
            .children(claim)
            .child(
                input("bet")
                    .variant("number")
                    .label("Bet (sats)")
                    .bind("casino.bet"),
            )
            .children(status.map(|(variant, text)| notice("status").variant(variant).text(text)))
            .child(
                row("play-actions").justify("between").align("center").wrap(true).children([
                    text("play-hint").variant("caption").text(unplayable.clone().unwrap_or_else(|| {
                        format!("Bets from {min_bet} to {max_bet} sats; a win pays twice the bet.")
                    })),
                    button("play")
                        .variant("primary")
                        .label("Bet")
                        .disabled(unplayable.is_some())
                        .on_press(Handler::action("play")),
                ]),
            ),
        card("history").title("Latest bets").child(
            list("history-list")
                .empty("No bets yet.")
                .children(latest.iter().map(|entry| history_row(entry, token))),
        ),
    ])
}

/// A bet or a prize of any session, as the history card shows it.
fn history_row(entry: &Entry, token: &str) -> vtree::Node {
    let id = format!("entry-{}", entry.id.0);
    let session = &entry.session.0 .1;
    let who = match session == token {
        true => "You".to_string(),
        false => format!("Player {}", nickname(session)),
    };
    let (what, sats) = match entry.deed {
        Deed::Played { won: 0 } => (
            format!("{who} bet {} sats and lost", entry.sats),
            badge(format!("{id}-sats")).text(format!("-{} sats", entry.sats)),
        ),
        Deed::Played { won } => (
            format!("{who} bet {} sats and won {won} sats", entry.sats),
            badge(format!("{id}-sats"))
                .variant("success")
                .text(format!("+{won} sats")),
        ),
        Deed::Won => (
            format!("{who} was paid a prize"),
            badge(format!("{id}-sats")).text(format!("{} sats", entry.sats)),
        ),
        _ => (
            entry.deed.describe(),
            badge(format!("{id}-sats")).text(format!("{} sats", entry.sats)),
        ),
    };
    row(id.clone()).justify("between").children([
        column(format!("{id}-what")).gap("none").children([
            text(format!("{id}-text")).text(what),
            text(format!("{id}-at"))
                .variant("caption")
                .text(utc(entry.at)),
        ]),
        sats,
    ])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pages_render() {
        let history = History::in_memory();
        history
            .log("casino", "abc")
            .record(50, Deed::Played { won: 0 });
        history
            .log("casino", "def")
            .record(50, Deed::Played { won: 100 });
        history.log("casino", "def").record(100, Deed::Won);
        history.log("faucet", "abc").record(100, Deed::Received);
        let latest = history.latest("casino", SHOWN_ENTRIES);
        assert_eq!(latest.len(), 3);
        let statuses = [
            Status::None,
            Status::Lost,
            Status::Won(100),
            Status::Refunded(50),
            Status::Sending,
            Status::Paid("Sent 100 sats.".into()),
            Status::Error("Payment failed".into()),
        ];
        // vtree panics on an id used twice anywhere in the tree.
        for status in &statuses {
            for min in [None, Some(1), Some(475)] {
                vtree::render(&page(0, 0, status, min, &[], "abc"));
                vtree::render(&page(1000, 90, status, min, &latest, "abc"));
            }
        }
    }

    #[test]
    fn bets_are_bounded_by_the_pot() {
        assert_eq!(max_bet(1000), 490);
        assert_eq!(min_bet(None), MIN_BET_SATS);
        assert_eq!(min_bet(Some(1)), MIN_BET_SATS);
        assert_eq!(min_bet(Some(475)), 475);
    }
}
