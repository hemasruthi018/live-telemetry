FROM node:20-slim

WORKDIR /app

COPY package.json .
RUN npm install --production

COPY index.js .

ENV NODE_ENV=production

EXPOSE 8006

CMD ["node", "index.js"]
