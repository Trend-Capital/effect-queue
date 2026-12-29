// Checks the documents of the repo: that every block of TypeScript in them compiles, and that every link leads somewhere.
// `bun run check:docs`, or with the documents to look at. `docs.util.spec.ts` runs the blocks that can run.
import { typeCheckExamples, writeExamples } from './docs-example.util.ts';
import { brokenLinks, readDocuments } from './docs.util.ts';

const only = process.argv.slice(2);
const documents = await readDocuments();
const chosen = new Map([...documents].filter(([document]) => only.length === 0 || only.includes(document)));
const examples = await writeExamples(chosen);
const problems = [
  ...(await brokenLinks(documents)).map((link) => `${link} leads nowhere`),
  ...(await typeCheckExamples(examples)),
];
for (const problem of problems) {
  process.stderr.write(`${problem}\n`);
}
if (problems.length > 0) {
  process.exit(1);
}
process.stdout.write(
  `${examples.length} examples compile, and the links of ${documents.size} documents lead somewhere\n`,
);
