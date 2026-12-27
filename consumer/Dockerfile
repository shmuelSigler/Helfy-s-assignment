FROM node:22.14.0-alpine

WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci --omit=dev && mkdir logs && touch logs/events.jsonl && chown -R node:node logs
COPY index.js events.js metrics.js ./

USER node
EXPOSE 65530
CMD ["node", "index.js"]
