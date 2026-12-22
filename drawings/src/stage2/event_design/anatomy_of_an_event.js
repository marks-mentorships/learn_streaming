// size: 2000x1100
// out: images/stage2/event_design/anatomy_of_an_event.png
// Reader gets: each field of an event answers one question a reader would otherwise have to ask.
const rows = [
  ['"event_id": "evt-0002",', 'recognise repeats'],
  ['"event_type": "booking_created",', 'what happened'],
  ['"booking_id": 1105,', 'which booking'],
  ['"user_id": 76, "listing_id": 26,', 'the facts'],
  ['"city": "Hanoi", "amount": 3600000,', 'the facts'],
  ['"event_time": "2026-03-02T09:01:08Z",', 'when it happened'],
  ['"received_at": "2026-03-02T09:01:10Z"', 'when the server got it'],
];
highlight(120, 140 + 5 * 120 - 46, 860, 66);
text('{', 80, 75, 50, 'start');
rows.forEach(([code, label], i) => {
  const y = 140 + i * 120;
  text(code, 130, y, 42, 'start');
  text(label, 1330, y, 46, 'start', i === 5 ? BLUE : INK);
  arrow([[1290, y - 14], [1180, y - 20], [1060, y - 14]], {});
});
text('}', 80, 960, 50, 'start');
signature();
