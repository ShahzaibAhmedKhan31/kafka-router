const fs = require('fs');
const path = require('path');
const config = require('../config');

const FALLBACK_DIR = config.fallback.dir;

// Ensure the directory exists on startup
if (!fs.existsSync(FALLBACK_DIR)) {
  fs.mkdirSync(FALLBACK_DIR, { recursive: true });
}

function generateFileName() {
  // Use timestamp + random suffix for uniqueness and ordering
  const timestamp = Date.now();
  const random = Math.random().toString(36).substring(2, 8);
  return `${timestamp}-${random}.json`;
}

function writeEvent(event) {
  const fileName = generateFileName();
  const filePath = path.join(FALLBACK_DIR, fileName);

  fs.writeFileSync(filePath, JSON.stringify(event), 'utf-8');

  return fileName;
}

function getEventFiles() {
  const files = fs.readdirSync(FALLBACK_DIR);

  // Filter only .json files and sort by name (timestamp prefix ensures FIFO)
  return files
    .filter(f => f.endsWith('.json'))
    .sort();
}

function readEvent(fileName) {
  const filePath = path.join(FALLBACK_DIR, fileName);
  const content = fs.readFileSync(filePath, 'utf-8');
  return JSON.parse(content);
}

function deleteEvent(fileName) {
  const filePath = path.join(FALLBACK_DIR, fileName);
  fs.unlinkSync(filePath);
}

function hasEvents() {
  return getEventFiles().length > 0;
}

function getEventCount() {
  return getEventFiles().length;
}

module.exports = {
  writeEvent,
  getEventFiles,
  readEvent,
  deleteEvent,
  hasEvents,
  getEventCount
};