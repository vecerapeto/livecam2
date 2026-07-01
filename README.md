# LiveCam Hub backend

Backend pre platené video vysielanie:

- LiveKit tokeny pre video miestnosť
- Stripe Checkout platba 5 EUR
- chat divák ↔ vysielajúci cez Socket.IO
- registrácia a prihlásenie cez e-mail/heslo
- správa rolí používateľov cez `ADMIN_TOKEN`
- statický frontend v `public/index.html`

## Spustenie

1. Nainštaluj balíčky:

```bash
npm install
```

2. Skopíruj `.env.example` do `.env` a vyplň Stripe a LiveKit údaje.

3. Spusti aplikáciu:

```bash
npm run dev
```

4. Otvor `http://localhost:3000`.

Správa používateľov je na `http://localhost:3000/admin.html`. Zadaj tam hodnotu `ADMIN_TOKEN` z `.env` a konkrétnemu používateľovi prepni rolu na vysielajúceho.

## Stripe webhook

Pre lokálny vývoj môžeš použiť Stripe CLI:

```bash
stripe listen --forward-to localhost:3000/api/stripe/webhook
```

Webhook secret z CLI vlož do `STRIPE_WEBHOOK_SECRET`.

## Poznámky

Pri testovaní bez webhooku backend odomkne prístup aj po návrate zo Stripe Checkout cez endpoint `/api/payments/verify-session`. V produkcii nechaj zapnutý webhook, aby bol stav platby potvrdený serverovo.
