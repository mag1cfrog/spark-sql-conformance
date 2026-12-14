(() => {
    const root = '/spark-sql-conformance/';
    if (location.origin !== 'https://mag1cfrog.github.io' || !location.pathname.startsWith(root)
        || navigator.doNotTrack === '1' || navigator.globalPrivacyControl) return;

    // Capture the entry link before the leaderboard replaces it with its filters.
    const page = location.origin + location.pathname;
    const landing = new URL(page);
    const query = new URLSearchParams(location.search);
    for (const key of ['utm_source', 'utm_medium', 'utm_campaign', 'utm_content']) {
        const value = query.get(key);
        if (value && /^[\w.-]{1,64}$/.test(value)) landing.searchParams.set(key, value);
    }
    let referrer = '';
    if (document.referrer) {
        const from = new URL(document.referrer);
        referrer = from.origin;
        if (from.origin === location.origin) {
            referrer = from.pathname.startsWith(root) ? from.pathname : '';
            if (from.pathname.startsWith('/delta-arrow-reader/') && !landing.searchParams.has('utm_source')) {
                landing.searchParams.set('utm_source', 'delta-arrow-reader');
            }
        }
    }

    // A filter change is an interaction, never another pageview. Keep the
    // tracker off the critical path and handle clicks while it is loading.
    const ready = new Promise(resolve => {
        const script = document.createElement('script');
        script.src = 'https://cloud.umami.is/script.js';
        script.dataset.websiteId = 'da4a2050-9882-4804-9d16-3ad8e812ee42';
        script.dataset.autoTrack = 'false';
        script.referrerPolicy = 'no-referrer';
        script.onload = () => resolve(window.umami);
        script.onerror = () => resolve(null);
        document.head.append(script);
    });

    function track(name, data) {
        const title = document.title;
        ready.then(umami => umami?.track(props => ({
            ...props, title, url: name ? page : landing.href, referrer, name, data,
        }))).catch(() => {}); // Tracking must not interfere with the site.
    }
    // The leaderboard sets its title from the initial Spark selection.
    document.addEventListener('DOMContentLoaded', () => track(), {once: true});
    if (location.pathname === root + 'leaderboard.html') window.trackLeaderboard = track;
})();
