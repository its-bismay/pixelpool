# PixelPool frontend

React + TypeScript + Vite + Tailwind CSS v4. Uses shadcn preset `b3G1WYC2fA` (Base UI, Mira, Phosphor icons).

```sh
npm install
cp .env.example .env  # only if .env does not already exist
npm run dev
```

Start the Go backend separately from `backend/` using `go run ./cmd/server`. Vite serves on `http://localhost:5173` and communicates with `VITE_API_BASE_URL`. Only public frontend configuration belongs in this folder's environment file.

```sh
npm test
npm run lint
npm run build
npm run test:e2e
```

The browser tests use Google Chrome (installed locally) and mock the API, so they do not create Neon records or R2 objects. The backend provides separate live integration tests.
