FROM node:24-bookworm-slim AS deps
WORKDIR /app
RUN npm install -g pnpm@12.3.4
COPY package.json pnpm-lock.yaml pnpm-workspace.yaml ./
COPY packages/kit/package.json packages/kit/
COPY apps/person/package.json apps/person/
COPY apps/job/package.json apps/job/
COPY apps/cards/package.json apps/cards/
COPY apps/manage/package.json apps/manage/
RUN pnpm install --frozen-lockfile --prod
RUN cd packages/kit && node -e "require('@confluentinc/kafka-javascript')"

FROM node:24-bookworm-slim
ARG APP
ENV APP=$APP NODE_ENV=production
WORKDIR /app
COPY --from=deps /app ./
COPY tsconfig.json .
COPY packages packages
COPY apps apps
WORKDIR /app/apps/$APP
USER node
CMD ["node", "--import", "tsx", "src/main.ts"]
