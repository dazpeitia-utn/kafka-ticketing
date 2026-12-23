from ticketing.adapters.topics import SEAT_STATE, TOPICS


def test_topic_names_are_unique() -> None:
    assert len({spec.name for spec in TOPICS}) == len(TOPICS) == 7


def test_only_the_seat_state_is_compacted() -> None:
    compacted = [s.name for s in TOPICS if s.config["cleanup.policy"] == "compact"]
    assert compacted == [SEAT_STATE]
