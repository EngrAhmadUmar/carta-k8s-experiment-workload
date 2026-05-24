import * as fs from 'fs';
import * as path from 'path';
import * as http from 'http';
import * as https from 'https';
import * as url from 'url';

interface AuthTokens {
    accessToken: string;
    refreshToken: string;
    expiresAt: number;
    username: string;
}

export class TokenManager {
    private static instance: TokenManager;
    private tokens: AuthTokens | null = null;
    private readonly tokenFile = path.join(__dirname, 'auth-tokens.json');
    private readonly authBaseUrl = process.env.AUTH_BASE_URL || process.env.SERVER_AUTH_BASE_URL || 'http://carta-traefik.local';

    static get Instance(): TokenManager {
        if (!TokenManager.instance) {
            TokenManager.instance = new TokenManager();
        }
        return TokenManager.instance;
    }

    async login(username: string, password: string, baseUrl: string = this.authBaseUrl): Promise<AuthTokens> {
        console.log(`🔐 Logging in as ${username}...`);
        
        return new Promise((resolve, reject) => {
            try {
                const parsedUrl = url.parse(baseUrl);
                const isHttps = parsedUrl.protocol === 'https:';
                const client = isHttps ? https : http;
                
                const postData = JSON.stringify({ username, password });
                
                const options = {
                    hostname: parsedUrl.hostname,
                    port: parsedUrl.port || (isHttps ? 443 : 80),
                    path: '/api/auth/login',
                    method: 'POST',
                    headers: {
                        'Content-Type': 'application/json',
                        'Content-Length': Buffer.byteLength(postData)
                    }
                };

                const req = client.request(options, (res: any) => {
                    let data = '';
                    
                    res.on('data', (chunk: Buffer) => {
                        data += chunk;
                    });
                    
                    res.on('end', () => {
                        try {
                            if (res.statusCode !== 200) {
                                reject(new Error(`Login failed: ${res.statusCode} ${res.statusMessage}`));
                                return;
                            }

                            const cookies = res.headers['set-cookie'];
                            if (!cookies) {
                                reject(new Error('No cookies received from login'));
                                return;
                            }

                            // Extract refresh token from cookies
                            const refreshTokenMatch = cookies.join('; ').match(/Refresh-Token=([^;]+)/);
                            const refreshToken = refreshTokenMatch ? refreshTokenMatch[1] : '';

                            // Get access token from response body if available
                            const responseData = JSON.parse(data);
                            console.log('🔍 Login response data:', JSON.stringify(responseData, null, 2));
                            const accessToken = responseData.access_token || responseData.accessToken || responseData.token || '';

                            // Parse actual JWT expiration or use expires_in from response
                            let expiresAt: number;
                            if (responseData.expires_in) {
                                // Use expires_in from response (in seconds)
                                expiresAt = Date.now() + (responseData.expires_in * 1000);
                            } else if (accessToken) {
                                // Try to parse JWT to get actual expiration
                                try {
                                    const payload = JSON.parse(Buffer.from(accessToken.split('.')[1], 'base64').toString());
                                    if (payload.exp) {
                                        expiresAt = payload.exp * 1000; // JWT exp is in seconds
                                    } else {
                                        // Fallback: assume 15 minutes if no exp in JWT
                                        expiresAt = Date.now() + (15 * 60 * 1000);
                                    }
                                } catch {
                                    // If JWT parsing fails, use expires_in or default to 15 minutes
                                    expiresAt = Date.now() + (15 * 60 * 1000);
                                }
                            } else {
                                // Fallback: 15 minutes
                                expiresAt = Date.now() + (15 * 60 * 1000);
                            }

                            this.tokens = {
                                accessToken,
                                refreshToken,
                                expiresAt,
                                username
                            };

                            // Save tokens to file
                            this.saveTokens().then(() => {
                                console.log(`✅ Login successful for ${username}`);
                                console.log(`   Access Token: ${accessToken ? 'Present' : 'Missing'}`);
                                console.log(`   Refresh Token: ${refreshToken ? 'Present' : 'Missing'}`);
                                console.log(`   Expires: ${new Date(expiresAt).toISOString()}`);
                                resolve(this.tokens!);
                            }).catch(reject);
                        } catch (error) {
                            reject(error);
                        }
                    });
                });

                req.on('error', (error: Error) => {
                    reject(error);
                });

                req.write(postData);
                req.end();
                
            } catch (error) {
                reject(error);
            }
        });
    }

    async getValidTokens(): Promise<AuthTokens> {
        // Try to load from file first
        if (!this.tokens) {
            await this.loadTokens();
        }

        // Check if tokens are expired or missing
        if (!this.tokens || this.isExpired()) {
            console.log('🔄 Tokens expired or missing, logging in again...');
            await this.login('testuser12', 'testpass', this.authBaseUrl);
        }

        return this.tokens!;
    }

    getAccessToken(): string {
        if (!this.tokens) {
            throw new Error('No tokens available. Call getValidTokens() first.');
        }
        return this.tokens.accessToken;
    }

    getRefreshToken(): string {
        if (!this.tokens) {
            throw new Error('No tokens available. Call getValidTokens() first.');
        }
        return this.tokens.refreshToken;
    }

    private isExpired(): boolean {
        if (!this.tokens) return true;
        // Add 5 minute buffer before expiration
        return Date.now() > (this.tokens.expiresAt - (5 * 60 * 1000));
    }

    private async saveTokens(): Promise<void> {
        try {
            await fs.promises.writeFile(this.tokenFile, JSON.stringify(this.tokens, null, 2));
            console.log(`💾 Tokens saved to ${this.tokenFile}`);
        } catch (error) {
            console.error('❌ Failed to save tokens:', error);
        }
    }

    private async loadTokens(): Promise<void> {
        try {
            if (fs.existsSync(this.tokenFile)) {
                const data = await fs.promises.readFile(this.tokenFile, 'utf8');
                this.tokens = JSON.parse(data);
                console.log(`📂 Tokens loaded from ${this.tokenFile}`);
            }
        } catch (error) {
            console.error('❌ Failed to load tokens:', error);
            this.tokens = null;
        }
    }

    clearTokens(): void {
        this.tokens = null;
        try {
            if (fs.existsSync(this.tokenFile)) {
                fs.unlinkSync(this.tokenFile);
                console.log('🗑️ Tokens cleared');
            }
        } catch (error) {
            console.error('❌ Failed to clear tokens:', error);
        }
    }
}
