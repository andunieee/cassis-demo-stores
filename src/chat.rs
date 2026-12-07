//! Chat: a room where every message costs [`MESSAGE_SATS`], taken from a
//! balance filled [`DEPOSIT_SATS`] at a time. People are known by the iroh
//! key they connect with, and once they have deposited they may pick a
//! name, which is shown to everyone next to their messages.

use crate::cop::{
    min_invoice_sats, request_payment, unpayable, Flow, Icon, Out, Service, Sessions,
};
use crate::faucet::short;
use crate::history::{utc, Deed, History, Log};
use async_trait::async_trait;
use cassis_core::unix_now;
use hypereffect::vtree::{self, button, card, column, input, list, notice, row, text};
use hypereffect::{json, Action, Handler};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, VecDeque};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use tokio::sync::broadcast;
use tracing::{info, warn};

const DEPOSIT_SATS: u64 = 500;
const MESSAGE_SATS: u64 = 1;
const MAX_CHARS: usize = 280;
const MAX_NAME: usize = 24;
/// The most messages kept; older ones are dropped.
const KEPT_MESSAGES: usize = 500;
/// The most messages a flow is sent.
const SHOWN_MESSAGES: usize = 50;
/// The most messages the web page shows.
const PREVIEW_MESSAGES: usize = 10;

#[derive(Default, Serialize, Deserialize)]
struct User {
    /// Sats left to spend on messages.
    balance: u64,
    /// Sats ever deposited.
    deposited: u64,
    name: Option<String>,
}

#[derive(Clone, Serialize, Deserialize)]
struct Message {
    id: u64,
    /// The key of who wrote it.
    from: String,
    at: u64,
    text: String,
}

/// What `chat.json` holds.
#[derive(Default, Serialize, Deserialize)]
struct Saved {
    /// By iroh key.
    users: BTreeMap<String, User>,
    /// Oldest first.
    messages: VecDeque<Message>,
    /// The id of the next message.
    next: u64,
}

impl Saved {
    fn user(&self, key: &str) -> Option<&User> {
        self.users.get(key)
    }

    fn deposit(&mut self, key: &str, sats: u64) {
        let user = self.users.entry(key.to_string()).or_default();
        user.balance += sats;
        user.deposited += sats;
    }

    /// Name `key` `name`, if it has deposited and no one else goes by it.
    fn rename(&mut self, key: &str, name: &str) -> Result<(), String> {
        let name = name.trim();
        if name.is_empty() || name.chars().count() > MAX_NAME || name.chars().any(char::is_control)
        {
            return Err(format!("A name is 1 to {MAX_NAME} characters."));
        }
        let taken = self.users.iter().any(|(other, user)| {
            other != key
                && user
                    .name
                    .as_deref()
                    .is_some_and(|n| n.eq_ignore_ascii_case(name))
        });
        if taken {
            return Err("Someone else goes by that name.".into());
        }
        match self.users.get_mut(key) {
            Some(user) if user.deposited > 0 => {
                user.name = Some(name.to_string());
                Ok(())
            }
            _ => Err("Deposit first to pick a name.".into()),
        }
    }

    /// Post `text` as `key`, paid from its balance.
    fn post(&mut self, key: &str, text: &str) -> Result<(), String> {
        let text = text.trim();
        if text.is_empty() || text.chars().count() > MAX_CHARS {
            return Err(format!("1 to {MAX_CHARS} characters."));
        }
        let user = self
            .users
            .get_mut(key)
            .filter(|user| user.balance >= MESSAGE_SATS);
        let Some(user) = user else {
            return Err("No sats left: deposit to keep chatting.".into());
        };
        user.balance -= MESSAGE_SATS;
        self.messages.push_back(Message {
            id: self.next,
            from: key.to_string(),
            at: unix_now(),
            text: text.to_string(),
        });
        self.next += 1;
        while self.messages.len() > KEPT_MESSAGES {
            self.messages.pop_front();
        }
        Ok(())
    }

    /// Who `key` is to others: its name, or its shortened key.
    fn who(&self, key: &str) -> String {
        match self.user(key).and_then(|user| user.name.as_deref()) {
            Some(name) => format!("{name} · {}", short(key)),
            None => short(key),
        }
    }

    /// The last `count` messages, oldest first, with who wrote them.
    fn last(&self, count: usize) -> Vec<(Message, String)> {
        let skip = self.messages.len().saturating_sub(count);
        self.messages
            .iter()
            .skip(skip)
            .map(|message| (message.clone(), self.who(&message.from)))
            .collect()
    }
}

pub struct Chat {
    node: cassis_wallet::Node,
    path: PathBuf,
    saved: Mutex<Saved>,
    changed: broadcast::Sender<()>,
    sessions: Sessions<State>,
}

impl Chat {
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
            sessions: Sessions::new(history, "chat"),
        }))
    }

    /// Draw every flow again, as for a change of the networks that pay.
    pub fn refresh(&self) {
        let _ = self.changed.send(());
    }

    /// Fires when a balance, a name or the messages change.
    pub fn subscribe(&self) -> broadcast::Receiver<()> {
        self.changed.subscribe()
    }

    /// The messages ever posted.
    pub fn messages(&self) -> u64 {
        self.saved().next
    }

    /// Who every user that deposited is, with their balance and what they
    /// deposited in all, the biggest balance first.
    pub fn balances(&self) -> Vec<(String, u64, u64)> {
        let saved = self.saved();
        let mut users: Vec<_> = saved
            .users
            .iter()
            .map(|(key, user)| (saved.who(key), user.balance, user.deposited))
            .collect();
        users.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        users
    }

    fn saved(&self) -> std::sync::MutexGuard<'_, Saved> {
        self.saved.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Apply `change` and, if it went through, save and redraw every flow.
    fn change<T>(&self, change: impl FnOnce(&mut Saved) -> Result<T, String>) -> Result<T, String> {
        let mut saved = self.saved();
        let result = change(&mut saved)?;
        let json = serde_json::to_vec(&*saved).expect("serialize the chat");
        // Save while the lock is still held: two asynchronous deposits that
        // settle at once would otherwise race on the temporary file, and
        // the older one could be the last written.
        let tmp = self.path.with_extension("tmp");
        if let Err(error) =
            std::fs::write(&tmp, json).and_then(|_| std::fs::rename(&tmp, &self.path))
        {
            tracing::error!("save {}: {error}", self.path.display());
        }
        drop(saved);
        let _ = self.changed.send(());
        Ok(result)
    }
}

#[async_trait]
impl Service for Chat {
    fn name(&self) -> &'static str {
        "Chat"
    }

    fn description(&self) -> &'static str {
        "A chat room: deposit 500 sats, then 1 sat a message"
    }

    fn icon(&self) -> Icon {
        Icon {
            top: "#8ce99a",
            bottom: "#2b8a3e",
            shapes: "\
                <path d=\"M18 22h46a8 8 0 0 1 8 8v22a8 8 0 0 1-8 8H38l-12 10v-10h-8a8 8 0 0 1-8-8V30a8 8 0 0 1 8-8z\" fill=\"#ebfbee\"/>\
                <path d=\"M78 40h4a8 8 0 0 1 8 8v18a8 8 0 0 1-8 8h-4v9l-11-9H52a8 8 0 0 1-8-8v-2h20a14 14 0 0 0 14-14z\" fill=\"#b2f2bb\"/>\
                <g fill=\"#2f9e44\"><circle cx=\"28\" cy=\"41\" r=\"4.5\"/><circle cx=\"41\" cy=\"41\" r=\"4.5\"/>\
                <circle cx=\"54\" cy=\"41\" r=\"4.5\"/></g>",
        }
    }

    fn preview(&self) -> String {
        let saved = self.saved();
        let mut html = format!("<h2>{} message(s)</h2>", saved.next);
        let last = saved.last(PREVIEW_MESSAGES);
        if last.is_empty() {
            html.push_str("<p class=\"muted\">No messages yet.</p>");
        }
        for (message, who) in last {
            html.push_str(&format!(
                "<div class=\"card message\"><span class=\"muted\">{}</span>\n{}</div>",
                crate::web::escape(&who),
                crate::web::escape(&message.text)
            ));
        }
        html
    }

    async fn open(
        self: Arc<Self>,
        session: String,
        client: String,
        force_resume: bool,
        out: Out,
    ) -> Result<Option<Arc<dyn Flow>>, String> {
        let Some((state, log)) = self.sessions.open(session, force_resume) else {
            return Ok(None);
        };
        let name = self
            .saved()
            .user(&client)
            .and_then(|user| user.name.clone())
            .unwrap_or_default();
        let flow = Arc::new(ChatFlow {
            service: self.clone(),
            out: out.clone(),
            client,
            state,
            log,
        });
        out.signal(json!({"chat": {"text": "", "name": name}}))
            .await?;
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

/// What the user is told about their last deposit, name or message.
#[derive(Default)]
enum Status {
    #[default]
    None,
    Done(String),
    Error(String),
}

#[derive(Default)]
struct State {
    status: Status,
}

struct ChatFlow {
    service: Arc<Chat>,
    out: Out,
    /// The iroh key of the client, which the balance and name belong to.
    client: String,
    state: Arc<Mutex<State>>,
    log: Log,
}

impl ChatFlow {
    fn set(&self, status: Status) {
        self.state.lock().unwrap_or_else(|e| e.into_inner()).status = status;
    }

    async fn redraw(&self) -> Result<(), String> {
        let min = min_invoice_sats(&self.service.node);
        let page = {
            let saved = self.service.saved();
            let (balance, deposited) = saved
                .user(&self.client)
                .map_or((0, 0), |user| (user.balance, user.deposited));
            let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            page(View {
                messages: &saved.last(SHOWN_MESSAGES),
                me: &self.client,
                balance,
                deposited,
                status: &state.status,
                min,
                history: self.log.card(),
            })
        };
        self.out.redraw(page).await
    }

    async fn deposit(&self) -> Result<(), String> {
        self.set(Status::None);
        self.redraw().await?;
        let flow = (
            self.service.clone(),
            self.client.clone(),
            self.state.clone(),
            self.log.clone(),
        );
        request_payment(
            &self.service.node,
            &self.out,
            DEPOSIT_SATS,
            format!("{DEPOSIT_SATS} sats of chat"),
            async move {
                let (service, client, state, log) = flow;
                log.record(DEPOSIT_SATS, Deed::Deposited);
                state.lock().unwrap_or_else(|e| e.into_inner()).status =
                    Status::Done(format!("Deposited {DEPOSIT_SATS} sats."));
                let _ = service.change(|saved| {
                    saved.deposit(&client, DEPOSIT_SATS);
                    Ok(())
                });
                info!("chat: {DEPOSIT_SATS} sats deposited by {}", short(&client));
            },
        )
        .await
    }

    async fn rename(&self, action: &Action) -> Result<(), String> {
        let name = action
            .signal("chat.name")
            .and_then(|name| name.as_str())
            .unwrap_or_default();
        let status = match self
            .service
            .change(|saved| saved.rename(&self.client, name))
        {
            Ok(()) => Status::Done("Name saved.".into()),
            Err(error) => Status::Error(error),
        };
        self.set(status);
        self.redraw().await
    }

    async fn send(&self, action: &Action) -> Result<(), String> {
        let text = action
            .signal("chat.text")
            .and_then(|text| text.as_str())
            .unwrap_or_default();
        match self.service.change(|saved| saved.post(&self.client, text)) {
            Ok(()) => {
                self.set(Status::None);
                self.out.signal(json!({"chat": {"text": ""}})).await?;
            }
            Err(error) => self.set(Status::Error(error)),
        }
        self.redraw().await
    }
}

#[async_trait]
impl Flow for ChatFlow {
    async fn action(&self, action: Action) -> Result<(), String> {
        match action.name.as_str() {
            "deposit" => self.deposit().await,
            "rename" => self.rename(&action).await,
            "send" => self.send(&action).await,
            other => {
                warn!("unknown action {other}");
                Ok(())
            }
        }
    }
}

/// What a page is drawn from.
struct View<'a> {
    /// Oldest first, with who wrote each.
    messages: &'a [(Message, String)],
    /// The key of who the page is for.
    me: &'a str,
    balance: u64,
    deposited: u64,
    status: &'a Status,
    min: Option<u64>,
    history: Option<vtree::Node>,
}

fn page(view: View) -> vtree::Node {
    let status = match view.status {
        Status::None => None,
        Status::Done(text) => Some(notice("status").variant("success").text(text.as_str())),
        Status::Error(text) => Some(notice("status").variant("failure").text(text.as_str())),
    };
    let can_send = view.balance >= MESSAGE_SATS;
    let send_hint = match (can_send, view.deposited) {
        (true, _) => format!("{MESSAGE_SATS} sat a message."),
        (false, 0) => "Deposit to start chatting.".to_string(),
        (false, _) => "No sats left: deposit to keep chatting.".to_string(),
    };
    let unpayable = unpayable(view.min, DEPOSIT_SATS);
    let name = if view.deposited > 0 {
        column("name").children([
            input("name-input")
                .label(format!("Your name (max {MAX_NAME} chars)"))
                .bind("chat.name")
                .on_submit(Handler::action("rename")),
            row("name-actions").justify("end").child(
                button("rename")
                    .variant("secondary")
                    .label("Save name")
                    .on_press(Handler::action("rename")),
            ),
        ])
    } else {
        column("name").child(
            text("name-hint")
                .variant("caption")
                .text("Deposit once to pick a name others will see."),
        )
    };
    column("page")
        .children([
            column("heading").gap("none").children([
                text("title").variant("h1").text("Chat"),
                text("subtitle").variant("caption").text(format!(
                    "Deposit {DEPOSIT_SATS} sats at a time; each message takes {MESSAGE_SATS} sat of it."
                )),
            ]),
            card("room")
                .title("Room")
                .child(
                    list("messages")
                        .empty("No messages yet.")
                        .children(view.messages.iter().map(|(message, who)| {
                            let id = format!("message-{}", message.id);
                            let mine = if message.from == view.me { " (you)" } else { "" };
                            column(id.clone()).gap("none").children([
                                text(format!("{id}-from"))
                                    .variant("caption")
                                    .text(format!("{who}{mine} · {}", utc(message.at))),
                                text(format!("{id}-text")).text(message.text.as_str()),
                            ])
                        })),
                )
                .child(
                    input("text")
                        .label(format!("Message (max {MAX_CHARS} chars)"))
                        .bind("chat.text")
                        .disabled(!can_send)
                        .on_submit(Handler::action("send")),
                )
                .child(
                    row("send-actions")
                        .justify("end")
                        .align("center")
                        .wrap(true)
                        .children([
                            text("send-hint").variant("caption").text(send_hint),
                            button("send")
                                .variant("primary")
                                .label("Send")
                                .disabled(!can_send)
                                .on_press(Handler::action("send")),
                        ]),
                ),
            card("account")
                .title(format!("Balance: {} sat{}", view.balance, if view.balance == 1 { "" } else { "s" }))
                .children(status)
                .child(
                    row("deposit-actions")
                        .justify("end")
                        .align("center")
                        .wrap(true)
                        .children(unpayable.as_ref().map(|why| text("deposit-hint").variant("caption").text(why.as_str())))
                        .child(
                            button("deposit")
                                .variant("primary")
                                .label(format!("Deposit {DEPOSIT_SATS} sats"))
                                .disabled(unpayable.is_some())
                                .on_press(Handler::action("deposit")),
                        ),
                )
                .child(name),
        ])
        .children(view.history)
}

#[cfg(test)]
mod tests {
    use super::*;

    const ALICE: &str = "aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11";
    const BOB: &str = "bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22";

    #[test]
    fn messages_are_paid_from_the_balance() {
        let mut saved = Saved::default();
        assert!(saved.post(ALICE, "hi").is_err());
        saved.deposit(ALICE, 2);
        assert!(saved.post(ALICE, "   ").is_err());
        assert!(saved.post(ALICE, &"x".repeat(MAX_CHARS + 1)).is_err());
        assert_eq!(saved.user(ALICE).unwrap().balance, 2);
        saved.post(ALICE, " hi ").unwrap();
        saved.post(ALICE, "again").unwrap();
        assert!(saved.post(ALICE, "one more").is_err());
        assert_eq!(saved.user(ALICE).unwrap().balance, 0);
        let texts: Vec<_> = saved.last(10).into_iter().map(|(m, _)| m.text).collect();
        assert_eq!(texts, ["hi", "again"]);
        assert_eq!(saved.last(1)[0].0.id, 1);
    }

    #[test]
    fn old_messages_are_dropped() {
        let mut saved = Saved::default();
        saved.deposit(ALICE, KEPT_MESSAGES as u64 + 5);
        for i in 0..KEPT_MESSAGES + 5 {
            saved.post(ALICE, &i.to_string()).unwrap();
        }
        assert_eq!(saved.messages.len(), KEPT_MESSAGES);
        assert_eq!(saved.messages[0].text, "5");
    }

    #[test]
    fn names_need_a_deposit_and_are_unique() {
        let mut saved = Saved::default();
        assert!(saved.rename(ALICE, "alice").is_err());
        saved.deposit(ALICE, DEPOSIT_SATS);
        saved.post(ALICE, "hi").unwrap();
        assert_eq!(saved.last(1)[0].1, short(ALICE));
        saved.rename(ALICE, " alice ").unwrap();
        // The name shows on messages written before it was picked, too.
        assert_eq!(saved.last(1)[0].1, format!("alice · {}", short(ALICE)));
        saved.deposit(BOB, DEPOSIT_SATS);
        assert!(saved.rename(BOB, "ALICE").is_err());
        assert!(saved.rename(BOB, "").is_err());
        assert!(saved.rename(BOB, &"b".repeat(MAX_NAME + 1)).is_err());
        saved.rename(BOB, "bob").unwrap();
        // A name can be picked again, even when the balance is spent.
        saved.users.get_mut(ALICE).unwrap().balance = 0;
        saved.rename(ALICE, "Alice").unwrap();
    }

    #[test]
    fn pages_render() {
        let log = History::in_memory().log("chat", "abc");
        log.record(DEPOSIT_SATS, Deed::Deposited);
        let mut saved = Saved::default();
        saved.deposit(ALICE, DEPOSIT_SATS);
        saved.deposit(BOB, DEPOSIT_SATS);
        saved.post(ALICE, "hi").unwrap();
        saved.post(BOB, "hello").unwrap();
        let messages = saved.last(SHOWN_MESSAGES);
        let statuses = [
            Status::None,
            Status::Done("Name saved.".into()),
            Status::Error("No sats left".into()),
        ];
        // vtree panics on an id used twice anywhere in the tree.
        for status in &statuses {
            for min in [None, Some(1), Some(600)] {
                for (balance, deposited) in [(0, 0), (0, DEPOSIT_SATS), (5, DEPOSIT_SATS)] {
                    vtree::render(&page(View {
                        messages: &messages,
                        me: ALICE,
                        balance,
                        deposited,
                        status,
                        min,
                        history: log.card(),
                    }));
                }
            }
        }
    }
}
