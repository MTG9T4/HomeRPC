// Imported first by the CLI: ExperimentalWarning lines would land in the middle of `check` output. Other warnings still
// print, one line each.
process.removeAllListeners('warning');
process.on('warning', w => {
  if (w.name !== 'ExperimentalWarning') process.stderr.write(`${w.name}: ${w.message}\n`);
});
