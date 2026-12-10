import click


def _warn_ignored_slack_url(ctx, param, value):
    if value is not None and not ctx.resilient_parsing:
        click.echo(
            "Warning: --slack_url is deprecated and ignored; configure "
            "--google-chat-url to receive notifications.",
            err=True,
        )


ignored_slack_url = click.option(
    "--slack_url",
    "--slack-url",
    hidden=True,
    expose_value=False,
    callback=_warn_ignored_slack_url,
    default=None,
)


def google_chat_url(function):
    function = click.option(
        "--google_chat_url",
        "--google-chat-url",
        help="Google Chat incoming webhook URL.",
        default=None,
    )(function)
    return ignored_slack_url(function)


update_stac = click.option(
    "--update_stac",
    is_flag=True,
    default=False,
    help="Will fill a special report within all scenes from the source",
)
limit = click.option(
    "--limit",
    "-l",
    help="Limit the number of messages to transfer.",
    default=None,
)
