from django.db import models, migrations


class Migration(migrations.Migration):

    dependencies = [
        ('django_cron', '0003_cronjoblock'),
    ]

    operations = [
        migrations.AddField(
            model_name='cronjoblock',
            name='locked_by',
            field=models.CharField(max_length=200, default='', blank=True),
        ),
        migrations.AddField(
            model_name='cronjoblock',
            name='locked_at',
            field=models.DateTimeField(null=True, blank=True),
        ),
        migrations.AddField(
            model_name='cronjoblock',
            name='expires_at',
            field=models.DateTimeField(null=True, blank=True),
        ),
    ]
