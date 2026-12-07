//! Seeded inputs for property tests, without a dependency: splitmix64 and
//! strings drawn from the characters that break text handling (whitespace of
//! every kind, controls, quotes, escapes, multibyte and combining characters).
//! Built for tests only: the dev-only `test-clock` feature, which shipping
//! builds refuse, makes it available to the other crates' tests.

/// splitmix64: a seeded stream of numbers.
#[derive(Debug)]
pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Self {
        Self(seed)
    }

    pub fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    /// A number below `n`; 0 when `n` is 0.
    pub fn below(&mut self, n: u64) -> u64 {
        self.next_u64() % n.max(1)
    }

    /// An index below `n`.
    pub fn index(&mut self, n: usize) -> usize {
        usize::try_from(self.below(n as u64)).unwrap_or(0)
    }

    /// A number from `low` to `high`, both included.
    pub fn between(&mut self, low: u64, high: u64) -> u64 {
        low + self.below(high - low + 1)
    }

    /// True with probability `p`.
    pub fn chance(&mut self, p: f64) -> bool {
        (self.next_u64() >> 11) as f64 / (1u64 << 53) as f64 * 100.0 < p * 100.0
    }

    pub fn shuffle<T>(&mut self, items: &mut [T]) {
        for i in (1..items.len()).rev() {
            items.swap(i, self.index(i + 1));
        }
    }

    pub fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[self.index(items.len())]
    }

    /// A length: mostly short, sometimes at `edge` give or take two, sometimes
    /// anywhere up to twice `edge`.
    pub fn size(&mut self, edge: usize) -> usize {
        match self.below(8) {
            0..=2 => self.index(4),
            3..=4 => self.index(24),
            5 => edge.saturating_sub(2) + self.index(5),
            _ => self.index(edge * 2 + 1),
        }
    }

    /// One character, from `alphabet` half of the time and else from the
    /// characters that break text handling.
    pub fn char_from(&mut self, alphabet: &[char]) -> char {
        if !alphabet.is_empty() && self.chance(0.5) {
            return *self.pick(alphabet);
        }
        let pool = match self.below(5) {
            0 => WHITESPACE,
            1 => CONTROLS,
            2 => SYNTAX,
            3 => MULTIBYTE,
            _ => ASCII,
        };
        *self.pick(pool)
    }

    /// `chars` characters drawn as [`Self::char_from`] draws them.
    pub fn text_from(&mut self, alphabet: &[char], chars: usize) -> String {
        (0..chars).map(|_| self.char_from(alphabet)).collect()
    }

    /// A string of [`Self::size`] characters around `edge`.
    pub fn text(&mut self, edge: usize) -> String {
        let chars = self.size(edge);
        self.text_from(&[], chars)
    }

    /// Bytes of [`Self::size`] around `edge`, any value.
    pub fn bytes(&mut self, edge: usize) -> Vec<u8> {
        let length = self.size(edge);
        (0..length)
            .map(|_| self.next_u64().to_le_bytes()[0])
            .collect()
    }
}

/// Unicode `White_Space`, and two characters that look like it and are not.
const WHITESPACE: &[char] = &[
    ' ', '\t', '\n', '\r', '\u{b}', '\u{c}', '\u{85}', '\u{a0}', '\u{1680}', '\u{2000}',
    '\u{200a}', '\u{2028}', '\u{2029}', '\u{202f}', '\u{3000}', '\u{200b}', '\u{feff}',
];
const CONTROLS: &[char] = &[
    '\0', '\u{1}', '\u{1b}', '\u{1f}', '\u{7f}', '\u{80}', '\u{9f}',
];
const SYNTAX: &[char] = &[
    '\'', '"', '`', '\\', '%', '_', '-', '.', ':', '#', '/', '*', ';', '(', ')', '[', ']', '{',
    '}', '=', '+', '$', '?', '|',
];
const MULTIBYTE: &[char] = &[
    'é',
    'ß',
    'İ',
    '\u{212a}',
    '中',
    '😀',
    '\u{301}',
    '\u{fffd}',
    '\u{e000}',
    '\u{10ffff}',
    '٣',
    '１',
];
const ASCII: &[char] = &['a', 'z', 'A', 'Z', '0', '9', 'f', 'F', 'g'];
