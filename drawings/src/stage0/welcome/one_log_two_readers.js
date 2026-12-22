// size: 2000x1000
// out: images/stage0/welcome/one_log_two_readers.png
// Reader gets: the app adds events at the end of one log, and each reader keeps its own place in it.
const X = 470, W1 = 205, Y = 380, H1 = 200;
const FIRST = 36;   // python -m lab events | sed -n 37,43p : the start of the log answers meet_the_events
const events = [['evt-0039', '09:19:42'], ['evt-0040', '09:19:51'], ['evt-0034', '09:19:54'], ['evt-0041', '09:19:57'],
  ['evt-0042', '09:20:07'], ['evt-0043', '09:20:23'], ['evt-0044', '09:20:32']];
highlight(X + 2 * W1 + 6, Y + 8, W1 - 12, H1 - 16);                                // numbered before 0039, arrived after 0040
rect(70, 390, 250, 180);
text('booking', 195, 465, 48);
text('app', 195, 525, 48);
arrow([[330, 390], [560, 215], [1300, 180], [X + 6.5 * W1, Y - 20]], {});
text('new events go at the end', 1010, 120, 48);
events.forEach(([id, at], i) => {
  rect(X + i * W1, Y, W1, H1);
  text(String(FIRST + i), X + (i + 0.5) * W1, Y + 55, 40, 'middle', GREY);
  text(id, X + (i + 0.5) * W1, Y + 112, 42);
  text(at, X + (i + 0.5) * W1, Y + 165, 38, 'middle', GREY);
});
text('happened at 09:18:00, arrived late', X + 2.5 * W1, Y - 40, 40);
text('...', X - 50, Y + 112, 60);
arrow([[1130, 770], [1370, 700], [X + 5.5 * W1, Y + H1 + 20]], {});
arrow([[640, 770], [600, 690], [X + 0.6 * W1, Y + H1 + 20]], { stroke: BLUE });
rect(430, 780, 420, 110);
text('revenue table', 640, 850, 48);
rect(980, 780, 300, 110);
text('alerts', 1130, 850, 48);
signature();
