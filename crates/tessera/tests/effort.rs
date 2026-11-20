use tessera::generation::Effort;

#[test]
fn the_vocabulary_parses_and_prints_round_trip() {
    for effort in Effort::ALL {
        assert_eq!(effort.as_str().parse::<Effort>().unwrap(), effort);
        assert_eq!(effort.to_string(), effort.as_str());
    }
    let words: Vec<_> = Effort::ALL.iter().map(Effort::as_str).collect();
    assert_eq!(
        words,
        ["none", "minimal", "low", "medium", "high", "xhigh", "max"]
    );
}

#[test]
fn levels_order_from_none_to_max() {
    use Effort::*;
    assert!(Max > XHigh);
    assert!(XHigh > High);
    assert!(High > Medium);
    assert!(Medium > Low);
    assert!(Low > Minimal);
    assert!(Minimal > None);
}

#[test]
fn an_unknown_word_is_refused_naming_the_vocabulary() {
    let err = "ultra".parse::<Effort>().unwrap_err().to_string();
    assert!(err.contains("ultra"), "{err}");
    assert!(
        err.contains("none, minimal, low, medium, high, xhigh, max"),
        "{err}"
    );
}

#[test]
fn parsing_is_exact() {
    assert!("High".parse::<Effort>().is_err());
    assert!(" high".parse::<Effort>().is_err());
    assert!("".parse::<Effort>().is_err());
}
