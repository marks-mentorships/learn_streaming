// size: 2000x900
// out: images/stage8/event_time/two_clocks.png
// Reader gets: one event happened in one window and was received in a later one.
const X = 140, S = 28.5, Y = 520;            // S = pixels per minute
const x = m => X + m * S;
highlight(x(0) + 8, Y - 112, 15 * S - 16, 104);
arrow([[x(0), Y], [x(60) + 70, Y]], {});
['9:00', '9:15', '9:30', '9:45', '10:00'].forEach((t, i) => {
  line(x(i * 15), Y - 130, x(i * 15), Y + 30);
  text(t, x(i * 15), Y + 85, 44);
});
['window 9:00', 'window 9:15', 'window 9:30', 'window 9:45'].forEach((t, i) => text(t, x(i * 15 + 7.5), Y - 60, 40));
ell(x(14), Y, 34, 34, { fill: INK, fillStyle: 'solid' });
ell(x(31), Y, 34, 34, { stroke: BLUE, fill: BLUE, fillStyle: 'solid' });
arrow([[x(14), Y - 22], [x(17), Y - 200], [x(22.5), Y - 300], [x(31), Y - 25]], { strokeLineDash: [16, 12] });
text('happened 9:14', x(7), Y - 185, 46, 'middle');
text('event time', x(7), Y - 240, 40, 'middle', GREY);
text('received 9:31', x(38), Y - 185, 46, 'middle', BLUE);
text('processing time', x(38), Y - 240, 40, 'middle', GREY);
text('the same event, counted in the window of the clock you choose', W / 2, Y + 220, 40, 'middle', GREY);
signature();
