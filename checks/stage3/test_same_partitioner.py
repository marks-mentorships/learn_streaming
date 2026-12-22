from lab import broker, check


@check.once
def get_reviews():
    check.run("same_partitioner")
    return broker.records("same-partitioner.reviews")


def test_every_review_is_there():
    reviews = get_reviews()
    assert len(reviews) == 148, f"the topic should hold 148 reviews, it holds {len(reviews)}"


def test_same_partition_as_the_booking():
    reviews = get_reviews()
    home = {m.key(): m.partition() for m in broker.records("same-partitioner.bookings")}
    wrong = sum(home.get(m.key()) != m.partition() for m in reviews)
    assert wrong == 0, f"{wrong} of {len(reviews)} reviews are in a different partition than their booking"
