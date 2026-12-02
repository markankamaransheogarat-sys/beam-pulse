# syntax=docker/dockerfile:1
FROM elixir:1.17-otp-27-alpine AS builder

RUN apk add --no-cache build-base git

WORKDIR /app

RUN mix local.hex --force && mix local.rebar --force

ENV MIX_ENV=prod

COPY mix.exs mix.lock* ./
RUN mix deps.get --only prod && mix deps.compile

COPY config config
COPY rel rel
COPY lib lib

RUN mix compile --warnings-as-errors && mix release

FROM alpine:3.24 AS runtime

RUN apk add --no-cache libstdc++ openssl ncurses-libs wget \
    && addgroup -S beampulse \
    && adduser -S beampulse -G beampulse

WORKDIR /app
COPY --from=builder --chown=beampulse:beampulse /app/_build/prod/rel/beam_pulse ./

USER beampulse
ENV HOME=/app PORT=4040

EXPOSE 4040

HEALTHCHECK --interval=15s --timeout=3s --start-period=5s --retries=3 \
  CMD wget -qO- http://127.0.0.1:4040/healthz >/dev/null || exit 1

CMD ["/app/bin/beam_pulse", "start"]
