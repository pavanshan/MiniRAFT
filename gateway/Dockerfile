FROM node:18-alpine

WORKDIR /app

# Install dependencies first (cached layer)
COPY package.json package-lock.json* ./
RUN npm install

# Copy source (overridden by bind-mount in dev)
COPY . .

EXPOSE 4000

# nodemon watches for changes — works with bind-mounted volume
CMD ["npx", "nodemon", "--watch", "server.js", "--watch", "public", "server.js"]
