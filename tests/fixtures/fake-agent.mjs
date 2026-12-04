import fs from 'node:fs';

const mode = process.argv[2] || 'success';

let input = '';
process.stdin.setEncoding('utf8');
process.stdin.on('data', (chunk) => {
  input += chunk;
});
process.stdin.on('end', () => {
  if (mode === 'hang') {
    console.log('agent started, will not exit');
    setInterval(() => {}, 1000);
    return;
  }
  if (mode === 'fail') {
    console.error('agent failed on purpose');
    process.exit(3);
  }
  fs.writeFileSync('NOTES.md', `prompt length: ${input.length}\n`, 'utf8');
  console.log('agent received prompt');
  console.log('agent wrote NOTES.md');
  process.exit(0);
});
