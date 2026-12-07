import { readFileSync } from 'node:fs';

const [path, ...extraArgs] = process.argv.slice(2);
if (!path || extraArgs.length > 0) {
  console.error('Usage: node check-op.mjs <design.op>');
  process.exit(2);
}

let document;
try {
  document = JSON.parse(readFileSync(path, 'utf8').replace(/^\uFEFF/, ''));
} catch (error) {
  console.error(`${path} — ${error.message}`);
  process.exit(1);
}

const errors = [];
const warnings = [];
const ids = new Set();
const references = [];
const pending = [];
let nodeCount = 0;
let pageCount = 0;

function isObject(value) {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function isNonEmptyString(value) {
  return typeof value === 'string' && value.trim().length > 0;
}

function collectChildren(children, location) {
  if (!Array.isArray(children)) {
    errors.push(`${location} must be an array.`);
    return;
  }
  children.forEach((node, index) => {
    pending.push({ node, location: `${location}[${index}]` });
  });
}

if (!isObject(document)) {
  errors.push('The document root must be an object.');
} else if ('pages' in document) {
  if (!Array.isArray(document.pages)) {
    errors.push('pages must be an array.');
  } else {
    pageCount = document.pages.length;
    document.pages.forEach((page, index) => {
      const location = `pages[${index}]`;
      if (!isObject(page)) {
        errors.push(`${location} must be an object.`);
        return;
      }
      collectChildren(page.children, `${location}.children`);
    });
  }
} else if ('children' in document) {
  pageCount = 1;
  collectChildren(document.children, 'children');
} else {
  errors.push('Expected a paged document (pages) or a legacy document (children).');
}

while (pending.length > 0) {
  const { node, location } = pending.pop();
  if (!isObject(node)) {
    errors.push(`${location} must be an object.`);
    continue;
  }
  nodeCount++;
  if (!isNonEmptyString(node.type)) {
    errors.push(`${location}.type must be a non-empty string.`);
  }
  if ('id' in node) {
    if (!isNonEmptyString(node.id)) {
      errors.push(`${location}.id must be a non-empty string.`);
    } else {
      if (ids.has(node.id)) warnings.push(`${location} repeats node ID ${node.id}.`);
      ids.add(node.id);
    }
  }
  if (node.type === 'ref') {
    if (!isNonEmptyString(node.ref)) {
      errors.push(`${location}.ref must be a non-empty string.`);
    } else {
      references.push({ id: node.ref, location });
    }
  }
  if ('children' in node) collectChildren(node.children, `${location}.children`);
}

for (const { id, location } of references) {
  if (!ids.has(id)) {
    warnings.push(`${location} references ${id}, which may come from an external library.`);
  }
}

for (const error of errors) console.error(`Error: ${error}`);
for (const warning of warnings) console.warn(`Warning: ${warning}`);
if (errors.length > 0) {
  console.error(`${path} — ${errors.length} structural error(s).`);
  process.exitCode = 1;
} else {
  console.log(`${path} — checked ${pageCount} page(s), ${nodeCount} node(s), ${warnings.length} warning(s).`);
}
