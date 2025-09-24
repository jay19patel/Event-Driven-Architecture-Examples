document.addEventListener('DOMContentLoaded', function() {
    const form = document.getElementById('taskForm');
    const messageDiv = document.getElementById('message');
    const submitBtn = document.getElementById('submitBtn');

    form.addEventListener('submit', async function(e) {
        e.preventDefault();

        const companyName = document.getElementById('companyName').value.trim();
        const taskId = document.getElementById('taskId').value.trim();

        if (!companyName) {
            showMessage('Please enter a company name', 'error');
            return;
        }

        // Show loading state
        submitBtn.disabled = true;
        submitBtn.textContent = 'Sending...';
        showMessage('Sending task to queue...', 'loading');

        try {
            const payload = {
                company_name: companyName
            };

            if (taskId) {
                payload.id = taskId;
            }

            const response = await fetch('/send-task', {
                method: 'POST',
                headers: {
                    'Content-Type': 'application/json',
                },
                body: JSON.stringify(payload)
            });

            const data = await response.json();

            if (response.ok) {
                showMessage(
                    `✅ Task sent successfully!<br>
                    <strong>Company:</strong> ${data.company_name}<br>
                    <strong>Task ID:</strong> ${data.task_id}<br>
                    <strong>Queue:</strong> ${data.queue}<br>
                    <em>Worker will process this task in ~20 seconds</em>`,
                    'success'
                );
                form.reset();
            } else {
                showMessage(`❌ Error: ${data.error}`, 'error');
            }
        } catch (error) {
            showMessage(`❌ Network error: ${error.message}`, 'error');
        } finally {
            submitBtn.disabled = false;
            submitBtn.textContent = 'Send Task to Queue';
        }
    });

    function showMessage(message, type) {
        messageDiv.innerHTML = message;
        messageDiv.className = `message ${type}`;
        messageDiv.style.display = 'block';

        if (type === 'success') {
            setTimeout(() => {
                messageDiv.style.display = 'none';
            }, 8000);
        }
    }
});