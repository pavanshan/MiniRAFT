FROM node:18-alpine

WORKDIR /app

# Install dependencies (cached layer)
COPY package.json package-lock.json* ./
RUN npm install

# Copy source — overridden at runtime by bind-mount
COPY . .

# Port is injected via environment variable
EXPOSE ${PORT}

# nodemon enables hot-reload when the bind-mounted source file is edited
CMD ["npx", "nodemon", "--watch", "server.js", "--signal", "SIGTERM", "server.js"]
