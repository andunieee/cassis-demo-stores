//! The pizzeria: a virtual pizza assembled from a menu of bases,
//! ingredients, toppings, extras and drinks, some sincere and some not.
//! Every pick adds sats to the bill. Some picks can be had "a little bit",
//! "normal", or "a big much", with the wording left to the ingredient.
//!
//! A paid pizza becomes a pending order on the account of the iroh key that
//! bought it. Its delivery estimate is two to ten hours away, and is drawn
//! again every time that key connects, because the driver is a subroutine
//! with no sense of time.

use crate::cop::{
    min_invoice_sats, request_payment, unpayable, Flow, Icon, Out, Service, Sessions,
};
use crate::faucet::short;
use crate::history::{utc, Deed, History, Log};
use async_trait::async_trait;
use cassis_core::unix_now;
use hypereffect::vtree::{
    self, badge, button, card, checkbox, column, list, notice, row, select, text,
};
use hypereffect::{json, Action, Handler, Value};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use tokio::sync::broadcast;
use tracing::{info, warn};

/// The soonest and latest a pizza is said to arrive, in hours.
const HOURS_MIN: u64 = 2;
const HOURS_MAX: u64 = 10;
/// The most pending orders kept per account; the oldest are dropped.
const KEPT_ORDERS: usize = 50;

/// One thing on the menu.
#[derive(Clone, Copy)]
struct Item {
    id: &'static str,
    name: &'static str,
    note: &'static str,
    /// What one helping costs.
    sats: u64,
    /// What a little, a normal amount and a big much are called, for picks
    /// that come in quantities.
    amounts: Option<[&'static str; 3]>,
}

const fn item(id: &'static str, name: &'static str, note: &'static str, sats: u64) -> Item {
    Item {
        id,
        name,
        note,
        sats,
        amounts: None,
    }
}

const fn measured(
    id: &'static str,
    name: &'static str,
    note: &'static str,
    sats: u64,
    amounts: [&'static str; 3],
) -> Item {
    Item {
        id,
        name,
        note,
        sats,
        amounts: Some(amounts),
    }
}

impl Item {
    /// What `level` helpings cost: none, a little, normal, or a big much.
    fn price(&self, level: u8) -> u64 {
        self.sats * u64::from(level)
    }

    fn amount(&self, level: u8) -> &'static str {
        match self.amounts {
            Some(amounts) => amounts[usize::from(level.clamp(1, 3) - 1)],
            None => "",
        }
    }
}

const BASES: &[Item] = &[
    item(
        "neapolitan",
        "Neapolitan-ish",
        "Dough with a sense of tradition and no paperwork.",
        10,
    ),
    item(
        "sourdough",
        "Sourdough Starter Named Kevin",
        "Kevin has been alive since 2019 and has opinions.",
        14,
    ),
    item(
        "charcoal",
        "Charcoal Black Dough",
        "Punk rock, but make it edible.",
        18,
    ),
    item(
        "gluten-free",
        "Gluten-Free Alibi",
        "Nobody will know. Probably nobody.",
        16,
    ),
    item(
        "deep-dish",
        "Chicago Deep Dish",
        "Legally a casserole; spiritually a mattress.",
        22,
    ),
    item(
        "matzo",
        "Matzo Emergency Base",
        "Passed over for flavor, again.",
        12,
    ),
    item(
        "pretzel",
        "Garlic Knot Pretzel Base",
        "A base that has already given up on moderation.",
        20,
    ),
    item(
        "cauliflower",
        "Cauliflower Crust (Sad)",
        "It is trying its best and we respect that.",
        15,
    ),
];

const INGREDIENTS: &[Item] = &[
    measured(
        "mozzarella",
        "Mozzarella",
        "The load-bearing cheese.",
        4,
        [
            "a polite dusting",
            "a normal amount",
            "a structurally irresponsible amount",
        ],
    ),
    measured(
        "pepperoni",
        "Pepperoni",
        "The currency of the pizza realm.",
        5,
        [
            "a token coin",
            "a respectable layer",
            "an act of pepperoni violence",
        ],
    ),
    measured(
        "pineapple",
        "Pineapple",
        "A geopolitical issue with juice.",
        6,
        [
            "one brave cube",
            "a controversial handful",
            "a full tropical incident",
        ],
    ),
    measured(
        "anchovies",
        "Anchovies",
        "Tiny fish with a big public relations problem.",
        3,
        [
            "a whisper of fish",
            "a normal fishy hum",
            "the whole school",
        ],
    ),
    measured(
        "mushrooms",
        "Mushrooms",
        "Forest floor, but on purpose.",
        4,
        [
            "one shy slice",
            "a reasonable woodland",
            "the entire forest floor",
        ],
    ),
    measured(
        "olives",
        "Black Olives",
        "Small, salty and deeply divisive.",
        4,
        [
            "a single olive, sliced",
            "a respectable scattering",
            "the olive singularity",
        ],
    ),
    measured(
        "onion",
        "Red Onion",
        "For when you want to cry at dinner.",
        3,
        ["a single tear", "a normal cry", "full weeping"],
    ),
    measured(
        "jalapeno",
        "Jalapeños",
        "A gentle negotiation with your sinuses.",
        3,
        [
            "a suggestion of heat",
            "a normal amount of regret",
            "a fire drill",
        ],
    ),
    measured(
        "corn",
        "Sweetcorn",
        "Yellow dots of controversy.",
        2,
        [
            "a few kernels",
            "a normal scoop of the yellow stuff",
            "kernel overflow",
        ],
    ),
    measured(
        "spinach",
        "Spinach",
        "A salad sneaking into a pizza.",
        2,
        [
            "one ironic leaf",
            "a normal green situation",
            "an entire salad",
        ],
    ),
    measured(
        "feta",
        "Feta",
        "Crumbly, briny and unbothered.",
        5,
        ["a crumble", "a normal sprinkle", "a feta landslide"],
    ),
    measured(
        "cheddar",
        "Cheddar",
        "Not traditional. Extremely committed.",
        4,
        [
            "a sad shred",
            "a normal cheddar situation",
            "cheddar apocalypse",
        ],
    ),
    measured(
        "goat-cheese",
        "Goat Cheese",
        "A little goes a long way; a lot goes everywhere.",
        6,
        ["a single dot", "a normal goat", "the entire goat"],
    ),
    measured(
        "capers",
        "Capers",
        "Tiny pickled grenades.",
        3,
        [
            "one lonely caper",
            "a normal caper situation",
            "caper anarchy",
        ],
    ),
    measured(
        "artichoke",
        "Artichoke Hearts",
        "A vegetable with a trust issue.",
        5,
        [
            "a broken heart",
            "a normal heartbreak",
            "cardiovascular chaos",
        ],
    ),
    measured(
        "truffle",
        "Truffle Oil",
        "A rumour with a price tag.",
        8,
        [
            "a rumour of truffle",
            "a normal truffle whisper",
            "a financier's mistake",
        ],
    ),
    measured(
        "gold-leaf",
        "Gold Leaf",
        "Nutritionally meaningless, socially load-bearing.",
        15,
        ["one flake", "a normal flex", "a small mortgage"],
    ),
];

const TOPPINGS: &[Item] = &[
    measured(
        "basil",
        "Fresh Basil",
        "The garnish that thinks it is in charge.",
        2,
        [
            "one leaf of garnish",
            "a normal herb situation",
            "basil jungle",
        ],
    ),
    measured(
        "hot-honey",
        "Hot Honey",
        "Sweet, spicy, sticky, sorry.",
        4,
        ["a drizzle", "a normal drizzle", "a bee-based emergency"],
    ),
    measured(
        "ranch",
        "Ranch Drizzle",
        "A condiment with no indoor voice.",
        3,
        ["a tiny ranch", "a normal ranch", "ranch swamp"],
    ),
    measured(
        "bbq",
        "BBQ Sauce",
        "Sticky diplomacy.",
        3,
        [
            "a polite squirt",
            "a normal squirt",
            "sauce containment failure",
        ],
    ),
    measured(
        "garlic-butter",
        "Garlic Butter Crust",
        "Your breath will arrive before you do.",
        4,
        ["a brush", "a normal brushing", "a butter crime scene"],
    ),
    measured(
        "parmesan",
        "Parmesan Snow",
        "Weather for people who love salt.",
        5,
        ["a dusting", "a normal snowfall", "a parmesan blizzard"],
    ),
    measured(
        "oregano",
        "Oregano",
        "The smell of a pizzeria and mild disappointment.",
        1,
        ["a pinch", "a normal pinch", "an oregano weather event"],
    ),
    measured(
        "chili-flakes",
        "Chili Flakes",
        "Tiny red warnings.",
        2,
        [
            "one cautious flake",
            "a normal level of spice",
            "a five-alarm garnish",
        ],
    ),
    measured(
        "prosciutto",
        "Prosciutto",
        "Fancy ham, draped dramatically.",
        6,
        [
            "one delicate ribbon",
            "a normal ham situation",
            "a prosciutto curtain",
        ],
    ),
    measured(
        "smoked-salmon",
        "Smoked Salmon",
        "A pizza that has been to a wedding.",
        7,
        [
            "one elegant sliver",
            "a normal salmon event",
            "the whole fjord",
        ],
    ),
    item(
        "fried-egg",
        "Fried Egg",
        "It is a pizza with an egg. No further questions.",
        6,
    ),
    measured(
        "sausage",
        "Sausage Crumbles",
        "Aggressively seasoned little rocks.",
        5,
        [
            "a few pebbles",
            "a normal rockslide",
            "sausage tectonic activity",
        ],
    ),
];

const EXTRAS: &[Item] = &[
    item(
        "tiny-table",
        "A Tiny Plastic Pizza Table",
        "So the lid does not touch the cheese. Essential.",
        1,
    ),
    item("apology", "A Handwritten Apology", "For the pineapple.", 2),
    item(
        "box-hat",
        "Pizza Box as a Hat",
        "Structured, breathable, free.",
        3,
    ),
    item(
        "sauce-roulette",
        "Dipping Sauce Roulette",
        "One of them is just mayonnaise. Good luck.",
        5,
    ),
    item(
        "napkins",
        "Extra Napkins (Optimistic)",
        "For a situation that will exceed them.",
        1,
    ),
    item(
        "candle",
        "A Single Birthday Candle",
        "It is someone's birthday somewhere.",
        2,
    ),
    item(
        "garlic-bread",
        "Garlic Bread (Side Quest)",
        "The pizza's louder cousin.",
        6,
    ),
    item(
        "approval",
        "A Gluten-Free Friend's Approval",
        "Fragile, but sincere.",
        4,
    ),
    item("extinguisher", "Fire Extinguisher", "For the jalapeños.", 7),
    item("support-ranch", "Emotional Support Ranch", "It listens.", 3),
    item(
        "certificate",
        "Certificate of Authenticity",
        "Printed on very serious paper.",
        9,
    ),
    item(
        "photo",
        "A Photo of the Pizza",
        "For the feed. The pizza will not wait.",
        3,
    ),
    item(
        "mystery",
        "Chef's Choice Mystery Extra",
        "Do not ask. The chef is not sure either.",
        1,
    ),
    item(
        "tip",
        "Tip for the Driver",
        "The driver is a subroutine, but it appreciates it.",
        10,
    ),
];

const DRINKS: &[Item] = &[
    measured(
        "cola",
        "Cola, Suspiciously Flat",
        "It has been open since Tuesday.",
        3,
        [
            "a sad splash",
            "a normal glass of disappointment",
            "the whole sad bottle",
        ],
    ),
    measured(
        "diet-cola",
        "Diet Cola (The Guilt-Free Lie)",
        "Zero sugar, all vibes.",
        3,
        [
            "a polite sip",
            "a normal can of denial",
            "a two-litre alibi",
        ],
    ),
    measured(
        "orange-soda",
        "Orange Soda From 1998",
        "Tastes like a school bus and summer.",
        4,
        [
            "a nostalgic mouthful",
            "a normal trip to 1998",
            "the entire decade",
        ],
    ),
    measured(
        "sparkling-water",
        "Sparkling Water, Aggressively Bubbly",
        "The bubbles have something to prove.",
        5,
        [
            "a gentle fizz",
            "a normal aggressive fizz",
            "a carbonated incident",
        ],
    ),
    item(
        "still-water",
        "Still Water, Mildly Judgmental",
        "It looked at your order and said nothing.",
        2,
    ),
    item(
        "iced-tea",
        "Iced Tea, Unsweetened and Disappointed",
        "A beverage with a sigh.",
        3,
    ),
    measured(
        "sweet-tea",
        "Sweet Tea (A Southern Apology)",
        "Sugar is the love language.",
        4,
        [
            "a small apology",
            "a normal apology",
            "a deeply southern apology",
        ],
    ),
    measured(
        "lemonade",
        "Lemonade, Pulp Nonfiction",
        "A true crime of citrus.",
        5,
        [
            "a little pulp",
            "a normal amount of pulp",
            "a documentary about pulp",
        ],
    ),
    item(
        "ginger-ale",
        "Ginger Ale for Your Stomach",
        "Mildly medicinal, strongly nostalgic.",
        4,
    ),
    item(
        "root-beer",
        "Root Beer (Tastes Like a Dentist)",
        "In a good way. Probably.",
        4,
    ),
    measured(
        "cold-brew",
        "Cold Brew, Now With Anxiety",
        "Sleep is a choice.",
        6,
        ["a sip", "a normal deadline", "a caffeine-based personality"],
    ),
    measured(
        "oat-latte",
        "Oat Milk Latte, Room Temperature",
        "Somewhere, a barista is disappointed.",
        7,
        ["a small tragedy", "a normal tragedy", "an oat milk opera"],
    ),
    measured(
        "hot-chocolate",
        "Hot Chocolate With Tiny Marshmallows",
        "Tiny marshmallows, enormous comfort.",
        6,
        [
            "a few marshmallows",
            "a normal marshmallow climate",
            "a marshmallow avalanche",
        ],
    ),
    measured(
        "beer",
        "Beer, Virtual",
        "Zero calories, all pretend.",
        8,
        [
            "a sad half",
            "a normal pint of pixels",
            "the whole virtual brewery",
        ],
    ),
    item(
        "wine",
        "Wine in a Can, Classy",
        "It has a little straw. It is fine.",
        9,
    ),
    item(
        "pickle-juice",
        "Pickle Juice Shot (Dare)",
        "You will make a face. Everyone will see.",
        1,
    ),
    item("milk", "Milk (Controversial)", "With pizza. Bold.", 2),
    item(
        "tap-water",
        "Bottled Tap Water, Premium",
        "Locally sourced from the tap.",
        5,
    ),
    item(
        "coconut-water",
        "Coconut Water (Electrolyte-Adjacent)",
        "Hydration with a hint of lie.",
        5,
    ),
    measured(
        "energy-drink",
        "Energy Drink: Legal Limit",
        "Heart palpitations, but make it branding.",
        7,
        [
            "a cautious sip",
            "a normal legal limit",
            "a cardiology appointment",
        ],
    ),
    item(
        "bartenders-choice",
        "The Bartender's Choice",
        "It is mostly ice and mystery.",
        6,
    ),
];

/// Every item on the menu, bases first.
fn all_items() -> impl Iterator<Item = &'static Item> {
    BASES
        .iter()
        .chain(INGREDIENTS)
        .chain(TOPPINGS)
        .chain(EXTRAS)
        .chain(DRINKS)
}

fn find(id: &str) -> Option<&'static Item> {
    all_items().find(|item| item.id == id)
}

fn is_base(id: &str) -> bool {
    BASES.iter().any(|base| base.id == id)
}

/// A uniform number of hours between [`HOURS_MIN`] and [`HOURS_MAX`].
fn random_hours() -> u64 {
    let mut bytes = [0; 8];
    getrandom::fill(&mut bytes).expect("the system has randomness");
    // 2^64 is not a multiple of 9, but the bias is below 1 in 10^17.
    HOURS_MIN + u64::from_le_bytes(bytes) % (HOURS_MAX - HOURS_MIN + 1)
}

/// One paid pizza waiting to arrive.
#[derive(Clone, Serialize, Deserialize)]
struct Order {
    id: u64,
    /// When it was paid for.
    at: u64,
    /// The delivery estimate, drawn again every time the account connects.
    eta: u64,
    /// The hours the last estimate was for.
    hours: u64,
    sats: u64,
    /// What was on it, as it was described when it was ordered.
    items: Vec<String>,
}

/// What `pizzeria.json` holds.
#[derive(Default, Serialize, Deserialize)]
struct Saved {
    /// Pending orders by iroh key.
    orders: BTreeMap<String, Vec<Order>>,
    /// The id of the next order.
    next: u64,
    pizzas: u64,
    sats: u64,
}

impl Saved {
    fn place(&mut self, client: &str, items: Vec<String>, sats: u64) -> Order {
        let now = unix_now();
        let hours = random_hours();
        let order = Order {
            id: self.next,
            at: now,
            eta: now + hours * 3_600,
            hours,
            sats,
            items,
        };
        self.next += 1;
        self.pizzas += 1;
        self.sats += sats;
        let orders = self.orders.entry(client.to_string()).or_default();
        orders.push(order.clone());
        while orders.len() > KEPT_ORDERS {
            orders.remove(0);
        }
        order
    }

    fn pending(&self, client: &str) -> &[Order] {
        self.orders.get(client).map(Vec::as_slice).unwrap_or(&[])
    }

    /// Draw the delivery estimate of every pending order of `client` again,
    /// so it is always a random two to ten hours from now.
    fn refresh_eta(&mut self, client: &str) {
        let now = unix_now();
        if let Some(orders) = self.orders.get_mut(client) {
            for order in orders {
                order.hours = random_hours();
                order.eta = now + order.hours * 3_600;
            }
        }
    }

    fn pending_count(&self) -> usize {
        self.orders.values().map(Vec::len).sum()
    }
}

pub struct Pizzeria {
    node: cassis_wallet::Node,
    path: PathBuf,
    saved: Mutex<Saved>,
    changed: broadcast::Sender<()>,
    sessions: Sessions<State>,
}

impl Pizzeria {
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
            sessions: Sessions::new(history, "pizzeria"),
        }))
    }

    /// Draw every flow again, as for a change of the networks that pay.
    pub fn refresh(&self) {
        let _ = self.changed.send(());
    }

    fn saved(&self) -> std::sync::MutexGuard<'_, Saved> {
        self.saved.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Apply `change` and save it.
    fn change<T>(&self, change: impl FnOnce(&mut Saved) -> T) -> T {
        let (result, json) = {
            let mut saved = self.saved();
            let result = change(&mut saved);
            (
                result,
                serde_json::to_vec(&*saved).expect("serialize the pizzeria"),
            )
        };
        let tmp = self.path.with_extension("tmp");
        if let Err(error) =
            std::fs::write(&tmp, json).and_then(|_| std::fs::rename(&tmp, &self.path))
        {
            tracing::error!("save {}: {error}", self.path.display());
        }
        let _ = self.changed.send(());
        result
    }
}

#[async_trait]
impl Service for Pizzeria {
    fn name(&self) -> &'static str {
        "Pizzeria"
    }

    fn description(&self) -> &'static str {
        "Build a virtual pizza, pay by the ingredient, wait two to ten hours"
    }

    fn icon(&self) -> Icon {
        Icon {
            top: "#ffc078",
            bottom: "#d9480f",
            shapes: "\
                <circle cx=\"50\" cy=\"52\" r=\"38\" fill=\"#f2c98a\"/>\
                <circle cx=\"50\" cy=\"52\" r=\"32\" fill=\"#ffd43b\"/>\
                <path d=\"M50 20a32 32 0 0 1 0 64z\" fill=\"#ffe066\"/>\
                <g fill=\"#e03131\">\
                <circle cx=\"38\" cy=\"38\" r=\"6\"/><circle cx=\"62\" cy=\"36\" r=\"5.5\"/>\
                <circle cx=\"34\" cy=\"60\" r=\"5\"/><circle cx=\"60\" cy=\"62\" r=\"6\"/>\
                <circle cx=\"48\" cy=\"49\" r=\"4\"/></g>\
                <g fill=\"#2f9e44\">\
                <ellipse cx=\"44\" cy=\"30\" rx=\"4\" ry=\"2.5\" transform=\"rotate(-25 44 30)\"/>\
                <ellipse cx=\"68\" cy=\"52\" rx=\"4\" ry=\"2.5\" transform=\"rotate(30 68 52)\"/></g>\
                <path d=\"M18 52a32 32 0 0 0 64 0\" fill=\"none\" stroke=\"#e8590c\" stroke-width=\"3\"/>",
        }
    }

    fn preview(&self) -> String {
        let saved = self.saved();
        format!(
            "<h2>{} pizza(s) ordered</h2><p class=\"muted\">{} sats spent; {} still waiting for delivery.</p>",
            saved.pizzas,
            saved.sats,
            saved.pending_count()
        )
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
        // Connecting is when the driver's vague sense of time is reset.
        self.change(|saved| saved.refresh_eta(&client));
        let flow = Arc::new(PizzaFlow {
            service: self.clone(),
            out: out.clone(),
            client,
            state,
            log,
        });
        let patch = {
            let mut state = flow.state.lock().unwrap_or_else(|e| e.into_inner());
            // An order notice from an earlier connection would carry the
            // delivery estimate it had then, which this connection redrew.
            state.status = Status::None;
            signals(&state)
        };
        out.signal(patch).await?;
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

/// What the customer is told about their last pick or order.
#[derive(Default)]
enum Status {
    #[default]
    None,
    Ordered(String),
    Error(String),
}

struct State {
    /// The id of the chosen base.
    base: String,
    /// Helpings of everything else: 0 is none, 1 a little, 2 normal, 3 a
    /// big much.
    chosen: BTreeMap<String, u8>,
    status: Status,
}

impl Default for State {
    fn default() -> Self {
        Self {
            base: BASES[0].id.to_string(),
            chosen: BTreeMap::new(),
            status: Status::None,
        }
    }
}

impl State {
    fn base(&self) -> &'static Item {
        find(&self.base)
            .filter(|item| is_base(item.id))
            .unwrap_or(&BASES[0])
    }

    fn level(&self, id: &str) -> u8 {
        self.chosen.get(id).copied().unwrap_or(0)
    }

    fn total(&self) -> u64 {
        self.base().sats
            + self
                .chosen
                .iter()
                .filter_map(|(id, level)| find(id).map(|item| item.price(*level)))
                .sum::<u64>()
    }

    /// What is on the pizza, in menu order, and what each thing costs.
    fn contents(&self) -> Vec<(String, u64)> {
        let base = self.base();
        let mut contents = vec![(format!("{} (base)", base.name), base.sats)];
        for item in all_items().filter(|item| !is_base(item.id)) {
            let level = self.level(item.id);
            if level == 0 {
                continue;
            }
            let what = match item.amounts {
                Some(_) => format!("{} — {}", item.name, item.amount(level)),
                None => item.name.to_string(),
            };
            contents.push((what, item.price(level)));
        }
        contents
    }

    /// Begin again with an empty pizza, keeping only `status`.
    fn clear(&mut self) {
        let status = std::mem::take(&mut self.status);
        *self = State {
            status,
            ..State::default()
        };
    }
}

/// The signal patch that makes the controls show `state`.
fn signals(state: &State) -> Value {
    let mut pizza = hypereffect::Map::new();
    pizza.insert("base".into(), json!(state.base));
    for item in all_items().filter(|item| !is_base(item.id)) {
        let level = state.level(item.id);
        let value = match item.amounts {
            Some(_) => json!(level.to_string()),
            None => json!(level > 0),
        };
        pizza.insert(item.id.into(), value);
    }
    json!({ "pizza": Value::Object(pizza) })
}

struct PizzaFlow {
    service: Arc<Pizzeria>,
    out: Out,
    /// The iroh key of the client, which pending orders belong to.
    client: String,
    state: Arc<Mutex<State>>,
    log: Log,
}

impl PizzaFlow {
    fn set(&self, status: Status) {
        self.state.lock().unwrap_or_else(|e| e.into_inner()).status = status;
    }

    async fn redraw(&self) -> Result<(), String> {
        let min = min_invoice_sats(&self.service.node);
        let page = {
            let saved = self.service.saved();
            let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            page(View {
                state: &state,
                orders: saved.pending(&self.client),
                me: &self.client,
                min,
                history: self.log.card(),
            })
        };
        self.out.redraw(page).await
    }

    fn choose(&self, action: &Action) {
        let Some(id) = action.payload_as::<String>() else {
            warn!("a pizza pick came without an id");
            return;
        };
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.status = Status::None;
        if id == "base" {
            let picked = action
                .signal("pizza.base")
                .and_then(Value::as_str)
                .unwrap_or_default();
            if is_base(picked) {
                state.base = picked.to_string();
            }
            return;
        }
        let Some(item) = find(&id).filter(|item| !is_base(item.id)) else {
            warn!("unknown pizza item {id:?}");
            return;
        };
        let Some(value) = action.signal(&format!("pizza.{id}")) else {
            return;
        };
        let level = match item.amounts {
            Some(_) => match value
                .as_str()
                .and_then(|level| level.parse::<u8>().ok())
                .filter(|level| *level <= 3)
            {
                Some(level) => level,
                None => return,
            },
            None => u8::from(value.as_bool().unwrap_or(false)),
        };
        if level == 0 {
            state.chosen.remove(item.id);
        } else {
            state.chosen.insert(item.id.to_string(), level);
        }
    }
}

#[async_trait]
impl Flow for PizzaFlow {
    async fn action(&self, action: Action) -> Result<(), String> {
        match action.name.as_str() {
            "choose" => {
                self.choose(&action);
                self.redraw().await
            }
            "pay" => {
                let (total, items) = {
                    let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
                    (state.total(), state.contents())
                };
                let min = min_invoice_sats(&self.service.node);
                if let Some(why) = unpayable(min, total) {
                    return {
                        self.set(Status::Error(why));
                        self.redraw().await
                    };
                }
                let summary = items.len();
                let description = format!("A virtual pizza with {summary} thing(s) on it");
                let flow = (
                    self.service.clone(),
                    self.out.clone(),
                    self.client.clone(),
                    self.state.clone(),
                    self.log.clone(),
                );
                request_payment(
                    &self.service.node,
                    &self.out,
                    total,
                    description,
                    async move {
                        let (service, out, client, state, log) = flow;
                        let names: Vec<String> = items.into_iter().map(|(what, _)| what).collect();
                        let order = service.change(|saved| saved.place(&client, names, total));
                        log.record(
                            total,
                            Deed::Ordered {
                                pizza: order.items.join(", "),
                            },
                        );
                        let patch = {
                            let mut state = state.lock().unwrap_or_else(|e| e.into_inner());
                            state.clear();
                            state.status = Status::Ordered(format!(
                            "Order #{} is in the oven. Estimated delivery: {} (about {} hours).",
                            order.id,
                            utc(order.eta),
                            order.hours
                        ));
                            signals(&state)
                        };
                        let _ = out.signal(patch).await;
                        // The order and the emptied pizza may each have
                        // redrawn the page; draw it once more, in step.
                        service.refresh();
                        info!("pizzeria: order #{} of {total} sats", order.id);
                    },
                )
                .await?;
                self.redraw().await
            }
            other => {
                warn!("unknown action {other}");
                Ok(())
            }
        }
    }
}

/// What a page is drawn from.
struct View<'a> {
    state: &'a State,
    /// Oldest first.
    orders: &'a [Order],
    /// The iroh key the orders belong to.
    me: &'a str,
    min: Option<u64>,
    history: Option<vtree::Node>,
}

fn menu_card(id: &str, title: &str, items: &[&'static Item]) -> vtree::Node {
    card(id)
        .title(title)
        .children(items.iter().map(|item| item_control(item)))
}

fn item_control(item: &'static Item) -> vtree::Node {
    let id = format!("item-{}", item.id);
    match item.amounts {
        Some(_) => {
            let mut options = vec![json!({"value": "0", "label": "none"})];
            for level in 1..=3u8 {
                options.push(json!({
                    "value": level.to_string(),
                    "label": format!("{} · +{} sats", item.amount(level), item.price(level)),
                }));
            }
            column(id.clone()).gap("none").children([
                text(format!("{id}-name")).text(item.name),
                text(format!("{id}-note"))
                    .variant("caption")
                    .text(item.note),
                select(format!("{id}-amount"))
                    .label("How much?")
                    .bind(format!("pizza.{}", item.id))
                    .on_change(Handler::action("choose").payload(item.id))
                    .options(options),
            ])
        }
        None => column(id.clone()).gap("none").children([
            checkbox(format!("{id}-check"))
                .label(format!("{} (+{} sats)", item.name, item.sats))
                .bind(format!("pizza.{}", item.id))
                .on_change(Handler::action("choose").payload(item.id)),
            text(format!("{id}-note"))
                .variant("caption")
                .text(item.note),
        ]),
    }
}

fn page(view: View) -> vtree::Node {
    let state = view.state;
    let contents = state.contents();
    let total = state.total();
    let unpayable = unpayable(view.min, total);
    let status = match &state.status {
        Status::None => None,
        Status::Ordered(text) => Some(notice("status").variant("success").text(text.as_str())),
        Status::Error(text) => Some(notice("status").variant("failure").text(text.as_str())),
    };
    let base = state.base();
    let ingredients: Vec<_> = INGREDIENTS.iter().collect();
    let toppings: Vec<_> = TOPPINGS.iter().collect();
    let extras: Vec<_> = EXTRAS.iter().collect();
    let drinks: Vec<_> = DRINKS.iter().collect();
    let orders = view.orders.iter().rev().map(|order| {
        let id = format!("order-{}", order.id);
        column(id.clone()).gap("none").children([
            row(format!("{id}-head"))
                .justify("between")
                .align("center")
                .wrap(true)
                .children([
                    text(format!("{id}-title"))
                        .text(format!("Order #{} · {} sats", order.id, order.sats)),
                    badge(format!("{id}-state"))
                        .variant("warning")
                        .text("in the oven"),
                ]),
            text(format!("{id}-items"))
                .variant("caption")
                .text(order.items.join(", ")),
            text(format!("{id}-eta")).variant("caption").text(format!(
                "Estimated delivery: {} (about {} hours)",
                utc(order.eta),
                order.hours
            )),
        ])
    });
    column("page")
        .children([
            column("heading").gap("none").children([
                text("title").variant("h1").text("Pizzeria"),
                text("subtitle").variant("caption").text(
                    "Virtual pizzas. Real sats. Delivery estimates that are always a little bit in the future.",
                ),
            ]),
            card("base")
                .title("Base")
                .children([
                    select("base-choice")
                        .label("Pick your foundation")
                        .bind("pizza.base")
                        .on_change(Handler::action("choose").payload("base"))
                        .options(
                            BASES
                                .iter()
                                .map(|base| json!({
                                    "value": base.id,
                                    "label": format!("{} · {} sats", base.name, base.sats),
                                }))
                                .collect::<Vec<_>>(),
                        ),
                    text("base-note").variant("caption").text(base.note),
                ]),
            menu_card("ingredients", "Ingredients", &ingredients),
            menu_card("toppings", "Toppings", &toppings),
            menu_card("extras", "Extras", &extras),
            menu_card("drinks", "Beverages", &drinks),
            card("pizza")
                .title("Your pizza")
                .child(
                    list("pizza-contents")
                        .empty("Just a base. Bold.")
                        .children(contents.iter().enumerate().map(|(i, (what, sats))| {
                            row(format!("pizza-content-{i}")).justify("between").children([
                                text(format!("pizza-content-{i}-what")).text(what.as_str()),
                                text(format!("pizza-content-{i}-sats")).variant("caption").text(format!("{sats} sats")),
                            ])
                        })),
                )
                .children(status)
                .child(
                    row("pay-actions").justify("between").align("center").wrap(true).children([
                        text("total").variant("h3").text(format!("Total: {total} sats")),
                        button("pay")
                            .variant("primary")
                            .label(format!("Bake & pay {total} sats"))
                            .disabled(unpayable.is_some())
                            .on_press(Handler::action("pay")),
                    ]),
                )
                .children(
                    unpayable
                        .as_ref()
                        .map(|why| text("pay-hint").variant("caption").text(why.as_str())),
                ),
            card("orders")
                .title(format!("Pending orders ({})", view.orders.len()))
                .child(
                    text("orders-account")
                        .variant("caption")
                        .text(format!("Deliveries for the key {} — the estimate is redrawn every time you connect.", short(view.me))),
                )
                .child(
                    list("order-list")
                        .empty("Nothing is on its way. The oven is idle and a little sad.")
                        .children(orders),
                ),
        ])
        .children(view.history)
}

#[cfg(test)]
mod tests {
    use super::*;

    const ALICE: &str = "aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11";

    #[test]
    fn quantities_cost_more() {
        let mozzarella = find("mozzarella").unwrap();
        assert_eq!(mozzarella.price(0), 0);
        assert_eq!(mozzarella.price(1), mozzarella.sats);
        assert_eq!(mozzarella.price(2), mozzarella.sats * 2);
        assert_eq!(mozzarella.price(3), mozzarella.sats * 3);
        assert_eq!(mozzarella.amount(1), "a polite dusting");
        assert_eq!(mozzarella.amount(3), "a structurally irresponsible amount");
        assert_eq!(find("tiny-table").unwrap().amount(1), "");

        let mut state = State::default();
        assert_eq!(state.total(), BASES[0].sats);
        state.chosen.insert("mozzarella".into(), 2);
        state.chosen.insert("gold-leaf".into(), 1);
        state.chosen.insert("tiny-table".into(), 1);
        assert_eq!(state.total(), BASES[0].sats + 8 + 15 + 1);
        assert_eq!(state.contents().len(), 4);
        assert_eq!(state.contents()[1].0, "Mozzarella — a normal amount");
        state.chosen.insert("mozzarella".into(), 0);
        assert_eq!(state.total(), BASES[0].sats + 15 + 1);
        state.clear();
        assert_eq!(state.total(), BASES[0].sats);
        assert!(state.chosen.is_empty());
    }

    #[test]
    fn ids_are_unique_and_reachable() {
        let mut ids = std::collections::BTreeSet::new();
        for item in all_items() {
            assert!(ids.insert(item.id), "{} is on the menu twice", item.id);
            assert_eq!(find(item.id).map(|item| item.id), Some(item.id));
        }
        assert!(!is_base("mozzarella"));
        assert!(is_base("neapolitan"));
        assert!(ids.len() > 50);
    }

    #[test]
    fn delivery_is_two_to_ten_hours_away_and_redrawn() {
        for _ in 0..100 {
            let hours = random_hours();
            assert!((HOURS_MIN..=HOURS_MAX).contains(&hours));
        }
        let mut saved = Saved::default();
        let before = unix_now();
        let order = saved.place(ALICE, vec!["a base".into()], 10);
        assert!((HOURS_MIN..=HOURS_MAX).contains(&order.hours));
        assert!(order.eta >= before + HOURS_MIN * 3_600);
        assert!(order.eta <= unix_now() + HOURS_MAX * 3_600);
        assert_eq!(saved.pending(ALICE).len(), 1);
        assert_eq!(saved.pending_count(), 1);
        assert_eq!(saved.pizzas, 1);
        assert_eq!(saved.sats, 10);

        // A later connection draws a fresh estimate, always in the future.
        let stale = saved.orders.get_mut(ALICE).unwrap();
        stale[0].eta = before;
        stale[0].hours = 0;
        saved.refresh_eta(ALICE);
        let order = &saved.pending(ALICE)[0];
        assert!((HOURS_MIN..=HOURS_MAX).contains(&order.hours));
        assert!(order.eta > unix_now() + HOURS_MIN * 3_600 - 1);
        // Other accounts are left alone.
        saved.place("bob", vec!["a base".into()], 10);
        saved.orders.get_mut("bob").unwrap()[0].eta = before;
        saved.refresh_eta(ALICE);
        assert_eq!(saved.orders["bob"][0].eta, before);
    }

    #[test]
    fn the_oldest_orders_are_dropped() {
        let mut saved = Saved::default();
        for i in 0..KEPT_ORDERS + 5 {
            saved.place(ALICE, vec![i.to_string()], 10);
        }
        assert_eq!(saved.pending(ALICE).len(), KEPT_ORDERS);
        assert_eq!(saved.pending(ALICE)[0].items[0], "5");
    }

    #[test]
    fn pages_render() {
        let log = History::in_memory().log("pizzeria", "abc");
        log.record(
            10,
            Deed::Ordered {
                pizza: "a base".into(),
            },
        );
        let mut saved = Saved::default();
        saved.place(ALICE, vec!["Mozzarella — a normal amount".into()], 25);
        let orders = saved.pending(ALICE);
        let mut busy = State::default();
        busy.chosen.insert("mozzarella".into(), 2);
        busy.chosen.insert("tiny-table".into(), 1);
        busy.base = "charcoal".into();
        let statuses = [
            Status::None,
            Status::Ordered("Order #0 is in the oven.".into()),
            Status::Error("Payments start at 475 sats.".into()),
        ];
        // vtree panics on an id used twice anywhere in the tree.
        for status in statuses {
            let state = State {
                status,
                ..State::default()
            };
            for (state, orders) in [(&state, &[][..]), (&busy, orders)] {
                for min in [None, Some(1), Some(475)] {
                    vtree::render(&page(View {
                        state,
                        orders,
                        me: ALICE,
                        min,
                        history: log.card(),
                    }));
                }
            }
        }
    }

    #[test]
    fn signals_show_the_pizza() {
        let mut state = State {
            base: "charcoal".into(),
            ..State::default()
        };
        state.chosen.insert("mozzarella".into(), 3);
        state.chosen.insert("tip".into(), 1);
        let patch = signals(&state);
        assert_eq!(patch["pizza"]["base"], "charcoal");
        assert_eq!(patch["pizza"]["mozzarella"], "3");
        assert_eq!(patch["pizza"]["tip"], true);
        assert_eq!(patch["pizza"]["pineapple"], "0");
    }
}
