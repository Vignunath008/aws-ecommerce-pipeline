# Order Pipeline Academy

An interactive, beginner-friendly course on how this pipeline works: 15 short lessons with an
animated pipeline scene, hands-on labs, a glossary, the real source files, and a browser
playground that validates, cleans and loads an order CSV with the same rules as the Lambda,
Glue job, load SQL and quality checks.

**Live:** https://pipeline-academy-sigma.vercel.app

It is one static page, `academy/index.html`, with no dependencies. It is deployed on Vercel
with this folder as the project's root directory: every push to `main` updates the live site.

## Edit and rebuild

Lesson text, glossary and the scene live in `src/content.js`; behaviour in `src/engine.js`;
layout and styles in `src/app.html`. The build embeds the repository files the lessons quote
(sample data, Lambda, DAG, Glue job, SQL, Terraform), so rebuild after changing either:

```bash
python academy/build.py
```

Commit the rebuilt `index.html` together with your source change.
