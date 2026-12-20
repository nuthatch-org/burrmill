//! Check that the decision trees proved by Rattle still match the Cargo code.
//! Replace helper calls with the corresponding inputs of the proof functions.

#[test]
fn refusal_branches_match_rattle() {
    fn body(source: &str, start: &str, end: &str) -> String {
        source
            .split_once(start)
            .unwrap()
            .1
            .split_once(end)
            .unwrap()
            .0
            .lines()
            .map(str::trim)
            .filter(|line| !line.starts_with("//"))
            .collect::<String>()
    }

    let rust = include_str!("../src/limbs.rs");
    let proof = include_str!("../src/limbs_proof.rt");
    let mut decisions = proof.split("\n            {\n").skip(1);
    for (start, replacements) in [
        (
            "let sign = self.is_negative();",
            &[("o.is_negative()", "other"), ("r.is_negative()", "sum")][..],
        ),
        (
            "fn checked_neg(self) -> Option<Self> {",
            &[
                ("self.is_min()", "minimum"),
                ("self.wrapping_neg()", "wrapped"),
            ],
        ),
        (
            "fn checked_sub(self, o: Self) -> Option<Self> {",
            &[
                ("o.checked_neg()", "negated"),
                ("Some(n) => self.checked_add(n)", "Some(_) => added"),
                ("self.is_negative()", "negative"),
                ("self.flip_sign_bit()", "flipped"),
            ],
        ),
    ] {
        let mut actual = body(rust, start, "\n    }");
        for &(call, input) in replacements {
            actual = actual.replace(call, input);
        }
        let proved = body(decisions.next().unwrap(), "", "\n            }");
        assert_eq!(actual, proved, "{start}");
    }
    assert!(decisions.next().is_none());
}
