// Limiteur à fenêtre fixe, une instance par socket.
function createLimiter(max, windowMs = 1000) {
    let start = Date.now();
    let count = 0;
    return function allow() {
        const now = Date.now();
        if (now - start >= windowMs) {
            start = now;
            count = 0;
        }
        return ++count <= max;
    };
}

module.exports = { createLimiter };