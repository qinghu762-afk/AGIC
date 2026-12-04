import fs from 'node:fs';
import path from 'node:path';

const JOURNAL_FILE = 'journal.jsonl';
const SNAPSHOT_FILE = 'snapshot.json';

export class Journal {
  constructor(dir) {
    this.dir = dir;
    this.file = path.join(dir, JOURNAL_FILE);
    this.snapshotFile = path.join(dir, SNAPSHOT_FILE);
    this.fd = null;
    this.seq = 0;
  }

  open() {
    fs.mkdirSync(this.dir, { recursive: true });
    const records = [];

    if (fs.existsSync(this.snapshotFile)) {
      const snapshot = JSON.parse(fs.readFileSync(this.snapshotFile, 'utf8'));
      this.seq = Number(snapshot.seq) || 0;
      records.push({ seq: this.seq, op: 'snapshot', data: snapshot.state });
    }

    if (fs.existsSync(this.file)) {
      const raw = fs.readFileSync(this.file, 'utf8');
      for (const line of raw.split('\n')) {
        if (!line.trim()) continue;
        let record;
        try {
          record = JSON.parse(line);
        } catch {
          continue;
        }
        if (!record || typeof record.seq !== 'number') continue;
        if (record.seq <= this.seq) continue;
        this.seq = record.seq;
        records.push(record);
      }
    }

    this.fd = fs.openSync(this.file, 'a');
    return records;
  }

  append(op, data) {
    if (this.fd === null) throw new Error('journal is not open');
    this.seq += 1;
    const record = { seq: this.seq, at: new Date().toISOString(), op, data };
    fs.writeSync(this.fd, JSON.stringify(record) + '\n');
    fs.fsyncSync(this.fd);
    return record;
  }

  compact(state) {
    if (this.fd !== null) {
      fs.closeSync(this.fd);
      this.fd = null;
    }
    const payload = JSON.stringify({ seq: this.seq, at: new Date().toISOString(), state }, null, 2);
    const tmp = this.snapshotFile + '.tmp';
    fs.writeFileSync(tmp, payload + '\n');
    fs.renameSync(tmp, this.snapshotFile);
    fs.writeFileSync(this.file, '');
    this.fd = fs.openSync(this.file, 'a');
    return this.seq;
  }

  close() {
    if (this.fd !== null) {
      fs.closeSync(this.fd);
      this.fd = null;
    }
  }
}
