# XtreamFilter Web UI

The React single-page app served by XtreamFilter. It uses React 19, TypeScript, Vite, Tailwind CSS 4, shadcn/ui components, and TanStack Query.

```bash
npm install
npm run dev      # hot reload; the API is expected on http://127.0.0.1:5000
npm run build    # type check, then build to dist/, which FastAPI serves
npm run lint     # oxlint
```

| Folder | What it holds |
| --- | --- |
| `src/api` | Requests, their types, and the TanStack Query hooks. `live.ts` keeps the pages up to date from `/api/events`: no hook asks at intervals |
| `src/pages` | One folder per page |
| `src/components/panels` | Side panels: a movie, a series, a source, a category |
| `src/components/player` | The built-in video player |
| `src/components/ui` | shadcn/ui components |
| `src/lib` | Helpers shared by the pages |

Colours are variables in `src/index.css`, with a value for the dark and for the light mode.

See [Development and tests](../doc/installation.md#development-and-tests) to run the whole application and its tests.
