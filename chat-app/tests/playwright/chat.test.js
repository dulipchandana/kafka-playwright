const { test, expect } = require('@playwright/test');

test.describe('Chat Application Tests', () => {
    test.beforeEach(async ({ page }) => {
        await page.goto('http://localhost:5000');
    });

    test('should load the main chat page', async ({ page }) => {
        await expect(page).toHaveTitle('Chat Application');
        await expect(page.locator('h1')).toHaveText('Chat Application');
    });

    test('should be able to send a message', async ({ page }) => {
        const testMessage = 'Test message ' + Date.now();
        
        // Type message
        await page.fill('#message', testMessage);
        
        // Click send button
        await page.click('#send');
        
        // Verify message appears in chat
        await expect(page.locator('.message-content')).toContainText(testMessage);
    });

    test('should display messages across multiple clients', async ({ browser }) => {
        // Create two browser contexts for two users
        const context1 = await browser.newContext();
        const context2 = await browser.newContext();
        
        const page1 = await context1.newPage();
        const page2 = await context2.newPage();
        
        // Navigate both pages to chat
        await page1.goto('http://localhost:5000');
        await page2.goto('http://localhost:5000');
        
        const testMessage = 'Cross-client test message ' + Date.now();
        
        // Send message from first client
        await page1.fill('#message', testMessage);
        await page1.click('#send');
        
        // Verify message appears in second client
        await expect(page2.locator('.message-content')).toContainText(testMessage);
        
        // Cleanup
        await context1.close();
        await context2.close();
    });

    test('should persist messages across page reloads', async ({ page }) => {
        const testMessage = 'Persistence test message ' + Date.now();
        
        // Send message
        await page.fill('#message', testMessage);
        await page.click('#send');
        
        // Reload page
        await page.reload();
        
        // Verify message still appears
        await expect(page.locator('.message-content')).toContainText(testMessage);
    });

    test('should handle special characters in messages', async ({ page }) => {
        const specialMessage = '!@#$%^&*()_+ Special चाराक्टर्स 你好 👋';
        
        // Send message with special characters
        await page.fill('#message', specialMessage);
        await page.click('#send');
        
        // Verify message appears correctly
        await expect(page.locator('.message-content')).toContainText(specialMessage);
    });
});
