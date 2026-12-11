//! In-process deterministic model-based simulation engine for fyrr tests.
//!
//! Inspired by Tear (`anomalyco/tear`): drives real production code with seeded
//! weighted action sequences, explicit failure identities, `StopDead` vs
//! `HealAndDrain` ending modes, swarm action masking, multi-pass step-framed
//! shrinking with secondary-bug harvesting, and portable `fyrrsim1_` replay
//! tokens. Built for tests only, with no extra dependencies.

use crate::testgen::Rng;
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::cmp::Ordering;
use std::collections::{BTreeMap, HashSet};
use std::fmt::{self, Debug, Display};
use std::future::Future;
use std::hash::Hash;

const TOKEN_PREFIX: &str = "fyrrsim1_";
const MAX_SECONDARY_BUGS: usize = 8;

/// One legal action offered by a model for the next step, with a positive draw weight.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Choice<A> {
    pub action: A,
    pub weight: u32,
}

impl<A> Choice<A> {
    pub const fn new(action: A) -> Self {
        Self { action, weight: 1 }
    }

    pub const fn weighted(action: A, weight: u32) -> Self {
        Self { action, weight }
    }
}

/// How a trial ends after its main steps.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EndingMode {
    /// Stop right after the fuzz steps and check safety invariants.
    StopDead,
    /// Stop injecting faults, run heal steps, and check convergence / liveness.
    HealAndDrain,
}

/// A named invariant or reply failure. `id` is the shrink target and triage
/// identity so shrinking never swaps one bug for another.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Failure {
    pub id: String,
    pub detail: String,
}

impl Failure {
    pub fn new(id: impl Into<String>, detail: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            detail: detail.into(),
        }
    }
}

impl Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "[{}] {}", self.id, self.detail)
    }
}

/// A self-contained, step-framed recording of one trial.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Tape<A> {
    pub seed: u64,
    pub ending: EndingMode,
    pub steps: Vec<A>,
    #[serde(default = "Vec::new", skip_serializing_if = "Vec::is_empty")]
    pub heal_steps: Vec<A>,
}

/// Failure decoding or encoding a `fyrrsim1_` replay token.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TokenError {
    Prefix,
    Base64(String),
    Json(String),
}

impl Display for TokenError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Prefix => write!(f, "replay token must start with `{TOKEN_PREFIX}`"),
            Self::Base64(msg) => write!(f, "invalid replay token base64: {msg}"),
            Self::Json(msg) => write!(f, "invalid replay token payload: {msg}"),
        }
    }
}

impl std::error::Error for TokenError {}

impl<A> Tape<A> {
    pub fn total_steps(&self) -> usize {
        self.steps.len() + self.heal_steps.len()
    }

    /// Encode this tape as a portable `fyrrsim1_...` replay token.
    pub fn encode_token(&self) -> Result<String, TokenError>
    where
        A: Serialize,
    {
        let json = serde_json::to_vec(self).map_err(|e| TokenError::Json(e.to_string()))?;
        Ok(format!("{TOKEN_PREFIX}{}", URL_SAFE_NO_PAD.encode(json)))
    }

    /// Decode a `fyrrsim1_...` replay token back into a tape.
    pub fn decode_token(token: &str) -> Result<Self, TokenError>
    where
        A: DeserializeOwned,
    {
        let payload = token
            .trim()
            .strip_prefix(TOKEN_PREFIX)
            .ok_or(TokenError::Prefix)?;
        let bytes = URL_SAFE_NO_PAD
            .decode(payload)
            .map_err(|e| TokenError::Base64(e.to_string()))?;
        serde_json::from_slice(&bytes).map_err(|e| TokenError::Json(e.to_string()))
    }
}

fn cmp_tape<A: Serialize>(a: &Tape<A>, b: &Tape<A>) -> Ordering {
    a.total_steps()
        .cmp(&b.total_steps())
        .then_with(|| {
            let ea = u8::from(a.ending == EndingMode::HealAndDrain);
            let eb = u8::from(b.ending == EndingMode::HealAndDrain);
            ea.cmp(&eb)
        })
        .then_with(|| {
            let sa = serde_json::to_vec(a).map_or(usize::MAX, |v| v.len());
            let sb = serde_json::to_vec(b).map_or(usize::MAX, |v| v.len());
            sa.cmp(&sb)
        })
}

/// Configuration for a simulation batch.
#[derive(Clone, Debug)]
pub struct Config {
    pub runs: usize,
    pub max_steps: usize,
    pub max_heal_steps: usize,
    pub seed: u64,
    pub drain_ratio: f64,
    pub swarm: bool,
    pub shrink_trials: usize,
    pub shrink_stalls: usize,
    pub bug: Option<String>,
}

impl Config {
    pub fn new(seed: u64) -> Self {
        Self {
            runs: 64,
            max_steps: 24,
            max_heal_steps: 6,
            seed,
            drain_ratio: 0.35,
            swarm: true,
            shrink_trials: 256,
            shrink_stalls: 64,
            bug: None,
        }
    }

    #[must_use]
    pub const fn runs(mut self, runs: usize) -> Self {
        self.runs = runs;
        self
    }

    #[must_use]
    pub const fn max_steps(mut self, max_steps: usize) -> Self {
        self.max_steps = max_steps;
        self
    }

    #[must_use]
    pub const fn max_heal_steps(mut self, max_heal_steps: usize) -> Self {
        self.max_heal_steps = max_heal_steps;
        self
    }

    #[must_use]
    pub const fn drain_ratio(mut self, drain_ratio: f64) -> Self {
        self.drain_ratio = drain_ratio;
        self
    }

    #[must_use]
    pub const fn swarm(mut self, swarm: bool) -> Self {
        self.swarm = swarm;
        self
    }

    #[must_use]
    pub const fn shrink_budget(mut self, max_trials: usize, max_stalls: usize) -> Self {
        self.shrink_trials = max_trials;
        self.shrink_stalls = max_stalls;
        self
    }

    #[must_use]
    pub fn plant_bug(mut self, bug: impl Into<String>) -> Self {
        self.bug = Some(bug.into());
        self
    }

    /// Apply optional `FYRR_SIM_SEED` and `FYRR_SIM_RUNS` overrides.
    #[must_use]
    pub fn from_env(mut self) -> Self {
        if let Ok(raw) = std::env::var("FYRR_SIM_SEED") {
            let trimmed = raw.trim();
            let parsed = trimmed
                .strip_prefix("0x")
                .or_else(|| trimmed.strip_prefix("0X"))
                .map_or_else(
                    || trimmed.parse::<u64>(),
                    |hex| u64::from_str_radix(hex, 16),
                );
            if let Ok(seed) = parsed {
                self.seed = seed;
            }
        }
        if let Ok(raw) = std::env::var("FYRR_SIM_RUNS")
            && let Ok(runs) = raw.trim().parse::<usize>()
            && runs > 0
        {
            self.runs = runs;
        }
        self
    }
}

/// A distinct failure discovered while shrinking another failure.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SecondaryFailure<A> {
    pub failure: Failure,
    pub tape: Tape<A>,
    pub token: String,
}

/// A minimized failing trial with a portable replay token.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Counterexample<A> {
    pub failure: Failure,
    pub tape: Tape<A>,
    pub original_steps: usize,
    pub shrink_trials: usize,
    pub token: String,
    pub secondary: Vec<SecondaryFailure<A>>,
}

impl<A: Debug> Display for Counterexample<A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(f, "simulation failed: {}", self.failure)?;
        writeln!(
            f,
            "seed: {}  ending: {:?}  steps: {} -> {} (shrink trials: {})",
            self.tape.seed,
            self.tape.ending,
            self.original_steps,
            self.tape.total_steps(),
            self.shrink_trials
        )?;
        writeln!(f, "replay: FYRR_SIM_REPLAY={}", self.token)?;
        writeln!(f, "steps:")?;
        for (i, action) in self.tape.steps.iter().enumerate() {
            writeln!(f, "  {:>2}. {action:?}", i + 1)?;
        }
        if !self.tape.heal_steps.is_empty() {
            writeln!(f, "heal_steps:")?;
            for (i, action) in self.tape.heal_steps.iter().enumerate() {
                writeln!(f, "  h{:>2}. {action:?}", i + 1)?;
            }
        }
        if !self.secondary.is_empty() {
            writeln!(f, "distinct secondary failures harvested during shrinking:")?;
            for sec in &self.secondary {
                writeln!(
                    f,
                    "  - {} ({} steps) FYRR_SIM_REPLAY={}",
                    sec.failure,
                    sec.tape.total_steps(),
                    sec.token
                )?;
            }
        }
        Ok(())
    }
}

/// Outcome of a simulation run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome<A> {
    Passed { runs: usize, total_steps: usize },
    Failed(Box<Counterexample<A>>),
}

impl<A: Debug> Outcome<A> {
    pub fn is_passed(&self) -> bool {
        matches!(self, Self::Passed { .. })
    }

    pub fn counterexample(&self) -> Option<&Counterexample<A>> {
        match self {
            Self::Passed { .. } => None,
            Self::Failed(ce) => Some(ce),
        }
    }

    /// Panic with the shrunk counterexample and replay token if the run failed.
    pub fn assert_passed(self) {
        if let Self::Failed(ce) = self {
            panic!("{ce}");
        }
    }
}

/// Stateful model driving real production code under test.
pub trait Model {
    type Action: Clone + Debug + PartialEq + Eq + Hash + Serialize + DeserializeOwned;
    type Harness;

    /// Open a fresh system under test for one trial.
    fn open(&self, seed: u64, bug: Option<&str>) -> impl Future<Output = Self::Harness>;

    /// Legal actions for the next step, read from the real system and optional thin state.
    fn choices(&self, harness: &Self::Harness) -> Vec<Choice<Self::Action>>;

    /// Heal actions used in [`EndingMode::HealAndDrain`] after fuzz steps finish.
    fn heal_choices(&self, _harness: &Self::Harness) -> Vec<Choice<Self::Action>> {
        Vec::new()
    }

    /// Execute one action on the real system and assert reply/action rules.
    fn step(
        &self,
        harness: &mut Self::Harness,
        action: &Self::Action,
    ) -> impl Future<Output = Result<(), Failure>>;

    /// Check invariants after boot and after every step.
    fn check(&self, harness: &Self::Harness) -> impl Future<Output = Result<(), Failure>>;

    /// Check convergence / liveness invariants at the end of [`EndingMode::HealAndDrain`].
    fn check_healed(
        &self,
        _harness: &mut Self::Harness,
    ) -> impl Future<Output = Result<(), Failure>> {
        async { Ok(()) }
    }

    /// Optional action-kind tag (0..64) for swarm testing.
    fn action_tag(&self, _action: &Self::Action) -> Option<u8> {
        None
    }

    /// Simpler variants of an action to try during shrinking (most preferred first).
    fn shrink_action(&self, _action: &Self::Action) -> Vec<Self::Action> {
        Vec::new()
    }
}

/// Failure observed during deterministic replay of a recorded tape.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplayFailure<A> {
    pub failure: Failure,
    /// Prefix of the replayed tape up to and including the step that failed.
    pub effective_tape: Tape<A>,
}

/// Replay a recorded tape deterministically against `model`.
pub async fn replay<M: Model>(
    model: &M,
    tape: &Tape<M::Action>,
    bug: Option<&str>,
) -> Result<(), ReplayFailure<M::Action>> {
    let mut harness = model.open(tape.seed, bug).await;
    let empty_tape = |ending| Tape {
        seed: tape.seed,
        ending,
        steps: Vec::new(),
        heal_steps: Vec::new(),
    };
    if let Err(failure) = model.check(&harness).await {
        return Err(ReplayFailure {
            failure,
            effective_tape: empty_tape(EndingMode::StopDead),
        });
    }
    let mut executed = Vec::with_capacity(tape.steps.len());
    for action in &tape.steps {
        executed.push(action.clone());
        if let Err(failure) = model.step(&mut harness, action).await {
            return Err(ReplayFailure {
                failure,
                effective_tape: Tape {
                    seed: tape.seed,
                    ending: EndingMode::StopDead,
                    steps: executed,
                    heal_steps: Vec::new(),
                },
            });
        }
        if let Err(failure) = model.check(&harness).await {
            return Err(ReplayFailure {
                failure,
                effective_tape: Tape {
                    seed: tape.seed,
                    ending: EndingMode::StopDead,
                    steps: executed,
                    heal_steps: Vec::new(),
                },
            });
        }
    }
    if tape.ending == EndingMode::HealAndDrain {
        let mut healed = Vec::with_capacity(tape.heal_steps.len());
        for action in &tape.heal_steps {
            healed.push(action.clone());
            if let Err(failure) = model.step(&mut harness, action).await {
                return Err(ReplayFailure {
                    failure,
                    effective_tape: Tape {
                        seed: tape.seed,
                        ending: EndingMode::HealAndDrain,
                        steps: executed,
                        heal_steps: healed,
                    },
                });
            }
            if let Err(failure) = model.check(&harness).await {
                return Err(ReplayFailure {
                    failure,
                    effective_tape: Tape {
                        seed: tape.seed,
                        ending: EndingMode::HealAndDrain,
                        steps: executed,
                        heal_steps: healed,
                    },
                });
            }
        }
        if let Err(failure) = model.check_healed(&mut harness).await {
            return Err(ReplayFailure {
                failure,
                effective_tape: Tape {
                    seed: tape.seed,
                    ending: EndingMode::HealAndDrain,
                    steps: executed,
                    heal_steps: healed,
                },
            });
        }
    }
    Ok(())
}

/// Run a simulation batch (or replay `FYRR_SIM_REPLAY` when set).
pub async fn run<M: Model>(model: &M, config: &Config) -> Outcome<M::Action> {
    if let Ok(token) = std::env::var("FYRR_SIM_REPLAY")
        && !token.trim().is_empty()
    {
        return match Tape::<M::Action>::decode_token(&token) {
            Ok(tape) => match replay(model, &tape, config.bug.as_deref()).await {
                Ok(()) => Outcome::Passed {
                    runs: 1,
                    total_steps: tape.total_steps(),
                },
                Err(fail) => {
                    let encoded = fail
                        .effective_tape
                        .encode_token()
                        .unwrap_or_else(|_| token.trim().to_owned());
                    Outcome::Failed(Box::new(Counterexample {
                        original_steps: tape.total_steps(),
                        shrink_trials: 0,
                        failure: fail.failure,
                        tape: fail.effective_tape,
                        token: encoded,
                        secondary: Vec::new(),
                    }))
                }
            },
            Err(err) => Outcome::Failed(Box::new(Counterexample {
                failure: Failure::new("replay-token-invalid", err.to_string()),
                tape: Tape {
                    seed: config.seed,
                    ending: EndingMode::StopDead,
                    steps: Vec::new(),
                    heal_steps: Vec::new(),
                },
                original_steps: 0,
                shrink_trials: 0,
                token: token.trim().to_owned(),
                secondary: Vec::new(),
            })),
        };
    }

    let mut master = Rng::new(config.seed);
    let mut total_steps = 0usize;
    for trial in 0..config.runs {
        let trial_seed = master.next_u64();
        let mut rng = Rng::new(trial_seed);
        let ending = if rng.chance(config.drain_ratio) {
            EndingMode::HealAndDrain
        } else {
            EndingMode::StopDead
        };
        // Keep the first trial and ~1/4 of trials unmasked so full combinations
        // always run alongside swarm subsets.
        let swarm_mask = if config.swarm && trial > 0 && rng.chance(0.75) {
            let mask = rng.next_u64();
            if mask == 0 { u64::MAX } else { mask }
        } else {
            u64::MAX
        };

        let mut harness = model.open(trial_seed, config.bug.as_deref()).await;
        if let Err(failure) = model.check(&harness).await {
            let tape = Tape {
                seed: trial_seed,
                ending: EndingMode::StopDead,
                steps: Vec::new(),
                heal_steps: Vec::new(),
            };
            return Outcome::Failed(Box::new(shrink(model, tape, failure, config).await));
        }

        let mut steps = Vec::with_capacity(config.max_steps);
        for _ in 0..config.max_steps {
            let choices = model.choices(&harness);
            let Some(action) = pick_weighted(&mut rng, model, &choices, swarm_mask) else {
                break;
            };
            steps.push(action.clone());
            total_steps += 1;
            if let Err(failure) = model.step(&mut harness, &action).await {
                let tape = Tape {
                    seed: trial_seed,
                    ending: EndingMode::StopDead,
                    steps,
                    heal_steps: Vec::new(),
                };
                return Outcome::Failed(Box::new(shrink(model, tape, failure, config).await));
            }
            if let Err(failure) = model.check(&harness).await {
                let tape = Tape {
                    seed: trial_seed,
                    ending: EndingMode::StopDead,
                    steps,
                    heal_steps: Vec::new(),
                };
                return Outcome::Failed(Box::new(shrink(model, tape, failure, config).await));
            }
        }

        if ending == EndingMode::HealAndDrain {
            let mut heal_steps = Vec::with_capacity(config.max_heal_steps);
            for _ in 0..config.max_heal_steps {
                let choices = model.heal_choices(&harness);
                let Some(action) = pick_weighted(&mut rng, model, &choices, u64::MAX) else {
                    break;
                };
                heal_steps.push(action.clone());
                total_steps += 1;
                if let Err(failure) = model.step(&mut harness, &action).await {
                    let tape = Tape {
                        seed: trial_seed,
                        ending: EndingMode::HealAndDrain,
                        steps,
                        heal_steps,
                    };
                    return Outcome::Failed(Box::new(shrink(model, tape, failure, config).await));
                }
                if let Err(failure) = model.check(&harness).await {
                    let tape = Tape {
                        seed: trial_seed,
                        ending: EndingMode::HealAndDrain,
                        steps,
                        heal_steps,
                    };
                    return Outcome::Failed(Box::new(shrink(model, tape, failure, config).await));
                }
            }
            if let Err(failure) = model.check_healed(&mut harness).await {
                let tape = Tape {
                    seed: trial_seed,
                    ending: EndingMode::HealAndDrain,
                    steps,
                    heal_steps,
                };
                return Outcome::Failed(Box::new(shrink(model, tape, failure, config).await));
            }
        }
    }

    Outcome::Passed {
        runs: config.runs,
        total_steps,
    }
}

fn pick_weighted<M: Model>(
    rng: &mut Rng,
    model: &M,
    choices: &[Choice<M::Action>],
    swarm_mask: u64,
) -> Option<M::Action> {
    if choices.is_empty() {
        return None;
    }
    let allowed = |c: &&Choice<M::Action>| {
        if c.weight == 0 {
            return false;
        }
        let Some(tag) = model.action_tag(&c.action) else {
            return true;
        };
        if tag >= 64 {
            return true;
        }
        (swarm_mask & (1u64 << tag)) != 0
    };
    let masked_total: u64 = choices
        .iter()
        .filter(allowed)
        .map(|c| u64::from(c.weight))
        .sum();
    let use_mask = masked_total > 0;
    let total: u64 = if use_mask {
        masked_total
    } else {
        choices.iter().map(|c| u64::from(c.weight)).sum()
    };
    if total == 0 {
        return None;
    }
    let mut draw = rng.below(total);
    for choice in choices {
        if choice.weight == 0 || (use_mask && !allowed(&choice)) {
            continue;
        }
        let w = u64::from(choice.weight);
        if draw < w {
            return Some(choice.action.clone());
        }
        draw -= w;
    }
    choices.last().map(|c| c.action.clone())
}

/// Multi-pass step-framed shrinker targeting `initial_failure.id` while
/// harvesting any distinct secondary failure identities discovered along the way.
pub async fn shrink<M: Model>(
    model: &M,
    initial_tape: Tape<M::Action>,
    initial_failure: Failure,
    config: &Config,
) -> Counterexample<M::Action> {
    let original_steps = initial_tape.total_steps();
    let mut session = ShrinkSession::new(
        model,
        initial_tape,
        initial_failure,
        config.shrink_trials,
        config.shrink_stalls,
        config.bug.as_deref(),
    );
    session.run().await;

    let sec_budget = (config.shrink_trials / 4).max(16);
    let mut secondary = Vec::with_capacity(session.secondary.len());
    for (_, (sec_failure, sec_tape)) in session.secondary {
        let mut sub = ShrinkSession::new(
            model,
            sec_tape,
            sec_failure,
            sec_budget,
            config.shrink_stalls,
            config.bug.as_deref(),
        );
        sub.run().await;
        let token = sub.best_tape.encode_token().unwrap_or_default();
        secondary.push(SecondaryFailure {
            failure: sub.best_failure,
            tape: sub.best_tape,
            token,
        });
    }

    let token = session.best_tape.encode_token().unwrap_or_default();
    Counterexample {
        failure: session.best_failure,
        tape: session.best_tape,
        original_steps,
        shrink_trials: session.trials,
        token,
        secondary,
    }
}

struct ShrinkSession<'a, M: Model> {
    model: &'a M,
    bug: Option<&'a str>,
    target_id: String,
    best_tape: Tape<M::Action>,
    best_failure: Failure,
    max_trials: usize,
    max_stalls: usize,
    trials: usize,
    stalls: usize,
    accepted_in_sweep: bool,
    seen: HashSet<Tape<M::Action>>,
    secondary: BTreeMap<String, (Failure, Tape<M::Action>)>,
}

impl<'a, M: Model> ShrinkSession<'a, M> {
    fn new(
        model: &'a M,
        initial_tape: Tape<M::Action>,
        initial_failure: Failure,
        max_trials: usize,
        max_stalls: usize,
        bug: Option<&'a str>,
    ) -> Self {
        let mut seen = HashSet::new();
        seen.insert(initial_tape.clone());
        Self {
            model,
            bug,
            target_id: initial_failure.id.clone(),
            best_tape: initial_tape,
            best_failure: initial_failure,
            max_trials,
            max_stalls,
            trials: 0,
            stalls: 0,
            accepted_in_sweep: false,
            seen,
            secondary: BTreeMap::new(),
        }
    }

    fn budget_ok(&self) -> bool {
        self.trials < self.max_trials && self.stalls < self.max_stalls
    }

    async fn try_candidate(&mut self, cand: Tape<M::Action>) -> bool {
        if !self.budget_ok() || !self.seen.insert(cand.clone()) {
            return false;
        }
        self.trials += 1;
        match replay(self.model, &cand, self.bug).await {
            Ok(()) => {
                self.stalls += 1;
                false
            }
            Err(ReplayFailure {
                failure,
                effective_tape,
            }) => {
                self.seen.insert(effective_tape.clone());
                if failure.id != self.target_id {
                    self.stalls += 1;
                    if self.secondary.len() < MAX_SECONDARY_BUGS
                        || self.secondary.contains_key(&failure.id)
                    {
                        let replace =
                            self.secondary.get(&failure.id).is_none_or(|(_, existing)| {
                                cmp_tape(&effective_tape, existing) == Ordering::Less
                            });
                        if replace {
                            self.secondary
                                .insert(failure.id.clone(), (failure, effective_tape));
                        }
                    }
                    return false;
                }
                if cmp_tape(&effective_tape, &self.best_tape) == Ordering::Less {
                    self.best_tape = effective_tape;
                    self.best_failure = failure;
                    self.stalls = 0;
                    self.accepted_in_sweep = true;
                    true
                } else {
                    self.stalls += 1;
                    false
                }
            }
        }
    }

    async fn run(&mut self) {
        while self.budget_ok() {
            self.accepted_in_sweep = false;
            self.pass_normalize_ending().await;
            self.pass_delete_chunks(false).await;
            self.pass_delete_chunks(true).await;
            self.pass_delete_single(false).await;
            self.pass_delete_single(true).await;
            self.pass_shrink_actions(false).await;
            self.pass_shrink_actions(true).await;
            if !self.accepted_in_sweep {
                break;
            }
        }
    }

    async fn pass_normalize_ending(&mut self) {
        if self.best_tape.ending == EndingMode::HealAndDrain {
            let cand = Tape {
                seed: self.best_tape.seed,
                ending: EndingMode::StopDead,
                steps: self.best_tape.steps.clone(),
                heal_steps: Vec::new(),
            };
            self.try_candidate(cand).await;
        }
    }

    async fn pass_delete_chunks(&mut self, heal: bool) {
        let len = if heal {
            self.best_tape.heal_steps.len()
        } else {
            self.best_tape.steps.len()
        };
        let mut chunk = len / 2;
        while chunk >= 2 && self.budget_ok() {
            let mut end = if heal {
                self.best_tape.heal_steps.len()
            } else {
                self.best_tape.steps.len()
            };
            while end > 0 && self.budget_ok() {
                let start = end.saturating_sub(chunk);
                let mut cand = self.best_tape.clone();
                let target = if heal {
                    &mut cand.heal_steps
                } else {
                    &mut cand.steps
                };
                if start < end && end <= target.len() {
                    target.drain(start..end);
                    if self.try_candidate(cand).await {
                        end = start.min(if heal {
                            self.best_tape.heal_steps.len()
                        } else {
                            self.best_tape.steps.len()
                        });
                        continue;
                    }
                }
                end = start;
            }
            chunk /= 2;
        }
    }

    async fn pass_delete_single(&mut self, heal: bool) {
        let mut idx = if heal {
            self.best_tape.heal_steps.len()
        } else {
            self.best_tape.steps.len()
        };
        while idx > 0 && self.budget_ok() {
            idx -= 1;
            let mut cand = self.best_tape.clone();
            let target = if heal {
                &mut cand.heal_steps
            } else {
                &mut cand.steps
            };
            if idx < target.len() {
                target.remove(idx);
                self.try_candidate(cand).await;
                idx = idx.min(if heal {
                    self.best_tape.heal_steps.len()
                } else {
                    self.best_tape.steps.len()
                });
            }
        }
    }

    async fn pass_shrink_actions(&mut self, heal: bool) {
        let mut idx = 0;
        while self.budget_ok() {
            let current = {
                let list = if heal {
                    &self.best_tape.heal_steps
                } else {
                    &self.best_tape.steps
                };
                let Some(item) = list.get(idx) else {
                    break;
                };
                item.clone()
            };
            for simpler in self.model.shrink_action(&current) {
                if !self.budget_ok() {
                    break;
                }
                let mut cand = self.best_tape.clone();
                let list = if heal {
                    &mut cand.heal_steps
                } else {
                    &mut cand.steps
                };
                if let Some(slot) = list.get_mut(idx) {
                    *slot = simpler;
                    if self.try_candidate(cand).await {
                        break;
                    }
                }
            }
            idx += 1;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::task::{Context, Poll, Waker};

    fn block_on<F: Future>(fut: F) -> F::Output {
        let mut fut = std::pin::pin!(fut);
        let mut cx = Context::from_waker(Waker::noop());
        match fut.as_mut().poll(&mut cx) {
            Poll::Ready(out) => out,
            Poll::Pending => panic!("in-memory sim test future returned Pending"),
        }
    }

    #[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
    enum CounterAction {
        Noise(u8),
        Add(u8),
        Heal,
    }

    struct CounterHarness {
        total: u32,
        promised: u32,
        bug: Option<String>,
        healed: bool,
    }

    struct CounterModel;

    impl Model for CounterModel {
        type Action = CounterAction;
        type Harness = CounterHarness;

        async fn open(&self, _seed: u64, bug: Option<&str>) -> CounterHarness {
            CounterHarness {
                total: 0,
                promised: 0,
                bug: bug.map(str::to_owned),
                healed: false,
            }
        }

        fn choices(&self, _h: &CounterHarness) -> Vec<Choice<CounterAction>> {
            vec![
                Choice::weighted(CounterAction::Noise(5), 3),
                Choice::weighted(CounterAction::Add(1), 2),
                Choice::weighted(CounterAction::Add(3), 1),
            ]
        }

        fn heal_choices(&self, h: &CounterHarness) -> Vec<Choice<CounterAction>> {
            if h.healed {
                Vec::new()
            } else {
                vec![Choice::new(CounterAction::Heal)]
            }
        }

        async fn step(
            &self,
            h: &mut CounterHarness,
            action: &CounterAction,
        ) -> Result<(), Failure> {
            match action {
                CounterAction::Noise(_) => {}
                CounterAction::Add(n) => {
                    h.promised += u32::from(*n);
                    h.total += u32::from(*n);
                    if h.bug.as_deref() == Some("skip-at-3") && h.total >= 3 {
                        h.total += 1;
                    }
                    if h.bug.as_deref() == Some("two-bugs") {
                        if h.total >= 6 {
                            return Err(Failure::new("overflow-six", "reached 6"));
                        }
                        if h.total == 4 {
                            return Err(Failure::new("hit-four", "hit 4"));
                        }
                    }
                }
                CounterAction::Heal => {
                    h.healed = true;
                }
            }
            Ok(())
        }

        async fn check(&self, h: &CounterHarness) -> Result<(), Failure> {
            if h.total != h.promised {
                return Err(Failure::new(
                    "total-agrees",
                    format!("total {} != promised {}", h.total, h.promised),
                ));
            }
            Ok(())
        }

        async fn check_healed(&self, h: &mut CounterHarness) -> Result<(), Failure> {
            if h.bug.as_deref() == Some("heal-broken") && h.total >= 2 {
                return Err(Failure::new("heal-liveness", "did not converge"));
            }
            Ok(())
        }

        fn action_tag(&self, action: &CounterAction) -> Option<u8> {
            Some(match action {
                CounterAction::Noise(_) => 0,
                CounterAction::Add(1) => 1,
                CounterAction::Add(_) => 2,
                CounterAction::Heal => 3,
            })
        }

        fn shrink_action(&self, action: &CounterAction) -> Vec<CounterAction> {
            match action {
                CounterAction::Add(n) if *n > 1 => vec![CounterAction::Add(1)],
                CounterAction::Noise(n) if *n > 0 => vec![CounterAction::Noise(0)],
                _ => Vec::new(),
            }
        }
    }

    #[test]
    fn passes_clean_and_shrinks_and_replays_planted_bugs() {
        // Clean model passes.
        let passed = block_on(run(&CounterModel, &Config::new(11).runs(40).max_steps(16)));
        assert!(passed.is_passed(), "clean model must pass: {passed:?}");

        // Planted safety bug strips all Noise steps down to a minimal sum-of-3 trace and replays via token.
        let cfg = Config::new(11)
            .runs(40)
            .max_steps(20)
            .plant_bug("skip-at-3");
        let outcome = block_on(run(&CounterModel, &cfg));
        let ce = outcome.counterexample().expect("must catch planted bug");
        assert_eq!(ce.failure.id, "total-agrees");
        assert_eq!(ce.tape.ending, EndingMode::StopDead);
        assert!(
            !ce.tape.steps.is_empty() && ce.tape.steps.len() <= 3,
            "expected minimal trace of 1..=3 steps, got {:?}",
            ce.tape.steps
        );
        let sum: u8 = ce
            .tape
            .steps
            .iter()
            .map(|a| match a {
                CounterAction::Add(n) => *n,
                other => panic!("shrinker left non-Add step: {other:?}"),
            })
            .sum();
        assert_eq!(sum, 3);
        let decoded = Tape::<CounterAction>::decode_token(&ce.token).unwrap();
        assert_eq!(decoded, ce.tape);
        let replayed = block_on(replay(&CounterModel, &decoded, Some("skip-at-3"))).unwrap_err();
        assert_eq!(replayed.failure.id, "total-agrees");

        // Heal-only liveness bug preserves HealAndDrain and shrinks noise away.
        let heal_cfg = Config::new(19)
            .runs(40)
            .max_steps(16)
            .drain_ratio(0.8)
            .plant_bug("heal-broken");
        let heal_out = block_on(run(&CounterModel, &heal_cfg));
        let heal_ce = heal_out.counterexample().expect("must catch heal bug");
        assert_eq!(heal_ce.failure.id, "heal-liveness");
        assert_eq!(heal_ce.tape.ending, EndingMode::HealAndDrain);
        assert!(
            !heal_ce.tape.steps.is_empty() && heal_ce.tape.steps.len() <= 2,
            "expected minimal heal trace of 1..=2 steps, got {:?}",
            heal_ce.tape.steps
        );
        assert!(
            heal_ce
                .tape
                .steps
                .iter()
                .all(|a| matches!(a, CounterAction::Add(_)))
        );
        assert!(heal_ce.tape.heal_steps.is_empty());

        // Shrinking preserves target failure identity and harvests distinct secondary failures.
        // Simplifying Add(3) -> Add(1) produces [Add(1), Add(3)] which hits total==4 ("hit-four").
        let initial = Tape {
            seed: 7,
            ending: EndingMode::StopDead,
            steps: vec![
                CounterAction::Add(3),
                CounterAction::Noise(5),
                CounterAction::Add(3),
            ],
            heal_steps: Vec::new(),
        };
        let mut two_cfg = Config::new(7).plant_bug("two-bugs");
        two_cfg.shrink_trials = 128;
        let shrunk = block_on(shrink(
            &CounterModel,
            initial,
            Failure::new("overflow-six", "reached 6"),
            &two_cfg,
        ));
        assert_eq!(shrunk.failure.id, "overflow-six");
        assert_eq!(
            shrunk.tape.steps,
            vec![CounterAction::Add(3), CounterAction::Add(3)]
        );
        assert!(
            shrunk.secondary.iter().any(|s| {
                s.failure.id == "hit-four"
                    && s.tape.steps == vec![CounterAction::Add(1), CounterAction::Add(3)]
            }),
            "expected secondary failure `hit-four` shrunk to [Add(1), Add(3)]: {:?}",
            shrunk.secondary
        );
    }
}
