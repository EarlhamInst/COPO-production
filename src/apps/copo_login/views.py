from allauth.account.forms import LoginForm
from django.contrib.auth import logout
from django.shortcuts import render


# Create your views here.
def copo_logout(request):
    logout(request)
    return render(request, 'copo/auth/logout.html', {})


def login(request):
    context = {
        'login_form': LoginForm(),
    }
    return render(request, 'copo/auth/login.html', context)
