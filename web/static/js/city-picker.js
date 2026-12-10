(function () {
    'use strict';

    function initCityPicker(picker) {
        const search = picker.querySelector('[data-city-search]');
        const results = picker.querySelector('[data-city-results]');
        const values = picker.querySelector('[data-city-values]');
        const selected = picker.querySelector('[data-city-selected]');
        const removeLabel = picker.querySelector('[data-city-remove-label]');
        let timer;
        let controller;
        let options = [];

        function showStatus(status) {
            for (const element of picker.querySelectorAll('[data-city-status]')) {
                element.hidden = element.dataset.cityStatus !== status;
            }
        }

        function render() {
            const chosen = new Set();
            selected.replaceChildren();
            for (const option of values.selectedOptions) {
                chosen.add(option.value);
                const button = document.createElement('button');
                button.type = 'button';
                button.className = 'btn btn-sm btn-outline-secondary mb-1 mr-1 text-wrap';
                button.textContent = option.text + ' ×';
                button.addEventListener('focus', function () {
                    button.setAttribute('aria-label', removeLabel.textContent + ' ' + option.text);
                });
                button.addEventListener('click', function () {
                    option.remove();
                    render();
                    search.focus();
                });
                selected.append(button);
            }

            results.replaceChildren();
            for (const option of options) {
                const button = document.createElement('button');
                button.type = 'button';
                button.className = 'list-group-item list-group-item-action py-1';
                button.textContent = option.label;
                button.disabled = chosen.has(option.rule);
                button.addEventListener('click', function () {
                    values.add(new Option(option.label, option.rule, false, true));
                    render();
                    search.focus();
                });
                results.append(button);
            }
            results.hidden = options.length === 0;
        }

        async function load(query, signal) {
            try {
                const url = window.nps.web_base_url + '/api/v1/index/cities?q=' + encodeURIComponent(query);
                const response = await fetch(url, {signal});
                if (!response.ok) throw new Error('city search failed');
                const matches = await response.json();
                if (signal.aborted) return;
                options = matches;
                render();
                showStatus(matches.length ? '' : 'empty');
            } catch (error) {
                if (!signal.aborted) showStatus('error');
            }
        }

        search.addEventListener('input', function () {
            clearTimeout(timer);
            if (controller) controller.abort();
            options = [];
            results.replaceChildren();
            results.hidden = true;
            const query = search.value.trim();
            showStatus(query ? 'loading' : '');
            if (!query) return;
            controller = new AbortController();
            const signal = controller.signal;
            timer = setTimeout(function () { load(query, signal); }, 250);
        });
        search.addEventListener('keydown', function (event) {
            if (event.key === 'Enter' && !event.isComposing) {
                event.preventDefault();
            }
        });
        render();
    }

    document.querySelectorAll('[data-city-picker]').forEach(initCityPicker);
})();
