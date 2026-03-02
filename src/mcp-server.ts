import { Server } from '@modelcontextprotocol/sdk/server/index.js';
import { StdioServerTransport } from '@modelcontextprotocol/sdk/server/stdio.js';
import { StreamableHTTPServerTransport } from '@modelcontextprotocol/sdk/server/streamableHttp.js';
import {
  CallToolRequestSchema,
  ListToolsRequestSchema,
  ListResourcesRequestSchema,
  ReadResourceRequestSchema,
  ListPromptsRequestSchema,
  isInitializeRequest,
} from '@modelcontextprotocol/sdk/types.js';
import { readFileSync } from 'fs';
import { createServer as createHttpServer, IncomingMessage, ServerResponse } from 'http';
import { randomUUID } from 'crypto';
import { fileURLToPath } from 'url';
import { dirname, join } from 'path';
import * as yaml from 'js-yaml';

import { ServerConfig, LegacyServerConfig, DEFAULT_WS_CONFIG, loadConfig } from './types/index.js';
import { FigmaWebSocketServer } from './websocket/websocket-server.js';
import { HandlerRegistry } from './handlers/index.js';
import { ResourceRegistry } from './resources/index.js';
import { FontService } from './services/font-service.js';
import { logger } from './utils/logger.js';

// Get package version dynamically
const __filename = fileURLToPath(import.meta.url);
const __dirname = dirname(__filename);
const packageJson = JSON.parse(readFileSync(join(__dirname, '..', 'package.json'), 'utf8'));
const VERSION = packageJson.version;

export class FigmaMCPServer {
  private server: Server;
  private wsServer: FigmaWebSocketServer;
  private handlerRegistry: HandlerRegistry;
  private resourceRegistry: ResourceRegistry;
  private config: ServerConfig;
  private fontService: FontService | null = null;

  // StreamableHTTP transport state
  private httpServer: ReturnType<typeof createHttpServer> | null = null;
  private httpTransports: Map<string, StreamableHTTPServerTransport> = new Map();
  private httpSessionServers: Map<string, Server> = new Map();

  constructor(configOverrides: Partial<ServerConfig> = {}) {
    // Load config from file system with overrides
    this.config = { ...loadConfig(), ...configOverrides };
    
    // Initialize MCP server
    this.server = new Server(
      {
        name: 'figma-mcp-write-server',
        version: VERSION,
      },
      {
        capabilities: {
          tools: {},
          resources: {},
          prompts: {},
        },
      }
    );

    // Initialize WebSocket server with legacy config
    const wsConfig: LegacyServerConfig = {
      ...DEFAULT_WS_CONFIG,
      port: this.config.port
    };
    this.wsServer = new FigmaWebSocketServer(wsConfig);

    // Initialize handler registry with WebSocket communication
    this.handlerRegistry = new HandlerRegistry(
      (request: any) => this.wsServer.sendToPlugin(request),
      this.wsServer,
      () => this.fontService // Provide FontService accessor
    );

    // Initialize resource registry
    this.resourceRegistry = new ResourceRegistry(
      (request: any) => this.wsServer.sendToPlugin(request)
    );

    // Listen for plugin connection to trigger sync if needed
    this.wsServer.on('pluginConnected', () => {
      this.onPluginConnected();
    });

    // Note: setupHandlers will be called after handler registration in start()
  }

  /**
   * Creates a new MCP Server instance with all handlers registered.
   * Used for both the stdio server and per-HTTP-session servers.
   */
  private createMCPServer(): Server {
    const mcpServer = new Server(
      { name: 'figma-mcp-write-server', version: VERSION },
      { capabilities: { tools: {}, resources: {}, prompts: {} } }
    );
    this.registerHandlersOnServer(mcpServer);
    return mcpServer;
  }

  /**
   * Registers all MCP request handlers on the given Server instance.
   * Shared registries (handlerRegistry, resourceRegistry) are used by all servers.
   */
  private registerHandlersOnServer(server: Server): void {
    server.setRequestHandler(ListToolsRequestSchema, async () => {
      return {
        tools: this.handlerRegistry.getTools(),
      };
    });

    server.setRequestHandler(ListResourcesRequestSchema, async () => {
      return {
        resources: await this.resourceRegistry.getResources(),
      };
    });

    server.setRequestHandler(ListPromptsRequestSchema, async () => {
      return {
        prompts: [],
      };
    });

    server.setRequestHandler(ReadResourceRequestSchema, async (request) => {
      const { uri } = request.params;

      logger.log(`📄 MCP resource request: ${uri}`);

      try {
        return await this.resourceRegistry.getResourceContent(uri);
      } catch (error) {
        const errorMessage = error instanceof Error ? error.toString() : String(error);

        return {
          uri: uri,
          contents: [
            {
              uri: uri,
              text: JSON.stringify({
                error: errorMessage,
                uri: uri,
                timestamp: new Date().toISOString()
              }, null, 2)
            }
          ]
        };
      }
    });

    server.setRequestHandler(CallToolRequestSchema, async (request) => {
      const { name, arguments: args } = request.params;

      logger.log(`🔧 MCP tool call received: ${name}`, args);

      try {
        return await this.handlerRegistry.handleToolCall(name, args || {});
      } catch (error) {
        const errorMessage = error instanceof Error ? error.toString() : String(error);

        const errorData = {
          error: errorMessage,
          tool: name,
          timestamp: new Date().toISOString()
        };

        return {
          content: [
            {
              type: "text",
              text: yaml.dump(errorData, {
                indent: 2,
                quotingType: '"',
                forceQuotes: false
              })
            }
          ],
          isError: true
        };
      }
    });
  }

  async start(): Promise<void> {
    // Start WebSocket server
    await this.wsServer.start();

    // Wait for handler registration before creating any MCP servers
    await this.handlerRegistry.waitForHandlerRegistration();

    // Create and start stdio MCP server
    this.server = this.createMCPServer();
    const stdioTransport = new StdioServerTransport();
    await this.server.connect(stdioTransport);

    // Optionally start StreamableHTTP transport
    if (this.config.httpTransport?.enabled) {
      await this.startHttpTransport();
    }

    // Initialize font database immediately (check state first)
    await this.initializeFontDatabase();

    logger.log('🚀 MCP server started, waiting for plugin connection...', {
      version: VERSION,
      pid: process.pid,
      parentPid: process.ppid,
      httpTransport: this.config.httpTransport?.enabled
        ? `http://${this.config.httpTransport.host}:${this.config.httpTransport.port}${this.config.httpTransport.endpoint}`
        : 'disabled'
    });

    // Reset health metrics after MCP server starts
    await this.resetHealthMetrics();
  }
  
  private async initializeFontDatabase(): Promise<void> {
    // Prevent multiple initializations
    if (this.fontService) {
      return;
    }

    try {
      if (this.config.fontDatabase?.enabled !== false) {
        // Create FontService which will handle database initialization
        this.fontService = new FontService(
          (request: any) => this.wsServer.sendToPlugin(request),
          {
            databasePath: this.config.fontDatabase?.databasePath,
            enableDatabase: true
          }
        );
      }
    } catch (error) {
      logger.warn('Failed to initialize font database:', error);
    }
  }

  private async onPluginConnected(): Promise<void> {
    logger.log('🔤 Checking font database status...');
    if (this.fontService) {
      // Check if sync is needed now that plugin is connected
      await this.fontService.checkAndSyncIfNeeded();
    } else {
      logger.log('🔤 Font Service not available');
    }
  }

  private async resetHealthMetrics(): Promise<void> {
    try {
      // Wait a moment for potential plugin connection, then reset metrics
      setTimeout(() => {
        this.wsServer.resetHealthMetrics();
      }, 500); // Short delay to allow any pending operations to complete
    } catch (error) {
      logger.error('Failed to reset health metrics:', error);
    }
  }

  async stop(): Promise<void> {
    // Close all HTTP sessions
    for (const [sessionId, transport] of this.httpTransports) {
      try {
        await transport.close();
      } catch (err) {
        logger.error(`Error closing HTTP session ${sessionId}:`, err);
      }
    }
    this.httpTransports.clear();

    for (const [sessionId, sessionServer] of this.httpSessionServers) {
      try {
        await sessionServer.close();
      } catch (err) {
        logger.error(`Error closing HTTP session server ${sessionId}:`, err);
      }
    }
    this.httpSessionServers.clear();

    // Close HTTP server
    if (this.httpServer) {
      await new Promise<void>((resolve) => {
        this.httpServer!.close(() => resolve());
      });
      this.httpServer = null;
    }

    await this.wsServer.stop();
    await this.server.close();
  }

  // ── StreamableHTTP Transport ──────────────────────────────────────────

  private async startHttpTransport(): Promise<void> {
    const { port, host, endpoint } = this.config.httpTransport;

    this.httpServer = createHttpServer(async (req: IncomingMessage, res: ServerResponse) => {
      const url = new URL(req.url || '', `http://${req.headers.host}`);
      if (url.pathname !== endpoint) {
        res.writeHead(404);
        res.end('Not Found');
        return;
      }

      // CORS headers
      res.setHeader('Access-Control-Allow-Origin', '*');
      res.setHeader('Access-Control-Allow-Methods', 'GET, POST, DELETE, OPTIONS');
      res.setHeader('Access-Control-Allow-Headers', 'Content-Type, Mcp-Session-Id, Last-Event-ID');
      res.setHeader('Access-Control-Expose-Headers', 'Mcp-Session-Id');

      if (req.method === 'OPTIONS') {
        res.writeHead(204);
        res.end();
        return;
      }

      try {
        if (req.method === 'POST') {
          await this.handleHttpPost(req, res);
        } else if (req.method === 'GET') {
          await this.handleHttpGet(req, res);
        } else if (req.method === 'DELETE') {
          await this.handleHttpDelete(req, res);
        } else {
          res.writeHead(405);
          res.end('Method Not Allowed');
        }
      } catch (error) {
        logger.error('HTTP transport error:', error);
        if (!res.headersSent) {
          res.writeHead(500, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({
            jsonrpc: '2.0',
            error: { code: -32603, message: 'Internal server error' },
            id: null
          }));
        }
      }
    });

    await new Promise<void>((resolve, reject) => {
      this.httpServer!.listen(port, host, () => {
        logger.log(`🌐 StreamableHTTP transport listening on http://${host}:${port}${endpoint}`);
        resolve();
      });
      this.httpServer!.on('error', reject);
    });
  }

  private async handleHttpPost(req: IncomingMessage, res: ServerResponse): Promise<void> {
    const body = await this.parseJsonBody(req);
    const sessionId = req.headers['mcp-session-id'] as string | undefined;

    if (sessionId && this.httpTransports.has(sessionId)) {
      // Existing session — route to its transport
      const transport = this.httpTransports.get(sessionId)!;
      await transport.handleRequest(req, res, body);
    } else if (!sessionId && isInitializeRequest(body)) {
      // New session initialization
      const transport = new StreamableHTTPServerTransport({
        sessionIdGenerator: () => randomUUID(),
        enableJsonResponse: this.config.httpTransport.enableJsonResponse,
        onsessioninitialized: (newSessionId: string) => {
          this.httpTransports.set(newSessionId, transport);
          logger.log(`🌐 HTTP session initialized: ${newSessionId}`);
        },
        onsessionclosed: (closedSessionId: string) => {
          this.cleanupHttpSession(closedSessionId);
        }
      });

      transport.onclose = () => {
        const sid = transport.sessionId;
        if (sid) this.cleanupHttpSession(sid);
      };

      // Create a new MCP Server for this session and connect
      const sessionServer = this.createMCPServer();
      await sessionServer.connect(transport);

      // Store server by session ID (available after connect processes initialize)
      if (transport.sessionId) {
        this.httpSessionServers.set(transport.sessionId, sessionServer);
      }

      await transport.handleRequest(req, res, body);
    } else {
      res.writeHead(400, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({
        jsonrpc: '2.0',
        error: { code: -32000, message: 'Bad Request: No valid session ID or not an initialize request' },
        id: null
      }));
    }
  }

  private async handleHttpGet(req: IncomingMessage, res: ServerResponse): Promise<void> {
    const sessionId = req.headers['mcp-session-id'] as string | undefined;
    if (!sessionId || !this.httpTransports.has(sessionId)) {
      res.writeHead(400);
      res.end('Invalid or missing session ID');
      return;
    }
    await this.httpTransports.get(sessionId)!.handleRequest(req, res);
  }

  private async handleHttpDelete(req: IncomingMessage, res: ServerResponse): Promise<void> {
    const sessionId = req.headers['mcp-session-id'] as string | undefined;
    if (!sessionId || !this.httpTransports.has(sessionId)) {
      res.writeHead(400);
      res.end('Invalid or missing session ID');
      return;
    }
    await this.httpTransports.get(sessionId)!.handleRequest(req, res);
  }

  private cleanupHttpSession(sessionId: string): void {
    logger.log(`🌐 Cleaning up HTTP session: ${sessionId}`);
    this.httpTransports.delete(sessionId);
    const sessionServer = this.httpSessionServers.get(sessionId);
    if (sessionServer) {
      sessionServer.close().catch(err => logger.error('Error closing session server:', err));
      this.httpSessionServers.delete(sessionId);
    }
  }

  private parseJsonBody(req: IncomingMessage): Promise<unknown> {
    return new Promise((resolve, reject) => {
      const MAX_BODY_SIZE = 1024 * 1024; // 1MB
      let body = '';
      let size = 0;

      req.on('data', (chunk: Buffer) => {
        size += chunk.length;
        if (size > MAX_BODY_SIZE) {
          req.destroy();
          reject(new Error('Request body too large'));
          return;
        }
        body += chunk.toString();
      });
      req.on('end', () => {
        try {
          resolve(JSON.parse(body));
        } catch {
          reject(new Error('Invalid JSON body'));
        }
      });
      req.on('error', reject);
    });
  }

  // ── Status & Config ─────────────────────────────────────────────────

  getConnectionStatus() {
    return {
      pluginConnected: this.wsServer.isPluginConnected(),
      connectionCount: this.wsServer.getConnectionCount(),
      port: this.config.port
    };
  }

  getConfig(): ServerConfig {
    return this.config;
  }
}