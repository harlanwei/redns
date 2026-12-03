# Dashboard

The dashboard is a Solid 2 single-page app built with Vite and Vercel's UI SDK
(`@ui-sdk/solid` + `@ui-sdk/core`). Styling is Tailwind CSS v4.

- `pnpm dev` — Vite dev server.
- `pnpm build` — production build into `dist/`.
- `pnpm check` — TypeScript checks.

Before using ui-sdk, follow the ui-sdk skill if it's installed, and read
`node_modules/@ui-sdk/solid/docs/llms.txt`. To build a new component, also
search `node_modules/@ui-sdk/solid/docs/core.md` by heading, and read
`rendering.md` next to it.

UI SDK parts are unstyled. Dashboard styles for them live in `src/app.css`
under the `components` layer; the SDK's required `layer.css` is imported first.
